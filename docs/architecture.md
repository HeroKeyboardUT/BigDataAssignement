# Kiến trúc & thiết kế

Tài liệu này gom các sơ đồ thiết kế của hệ thống. Mỗi sơ đồ là một file SVG vẽ tay trong `docs/diagrams/`
(tự đổi màu theo giao diện sáng/tối). Trang **Architecture** của web app hiển thị đúng các file này và cho tải về.
Ảnh PNG độ phân giải gấp đôi cho báo cáo: `python scripts/capture_figures.py --only diagrams`
(ra `reports/figures/diagram_*.png`).

## 0. Tổng quan: offline và serving

Hệ thống chia hai phần. **Offline** dựng kho, train mô hình và chấm điểm hàng loạt. **Serving** trả lời web từ kho và mô hình đã lưu.

```mermaid
flowchart LR
  subgraph OFF["Offline (CLI hcdw)"]
    CSV["File nguồn<br/>(CSV, JSON Lines, Parquet)"] --> ETL["hcdw etl<br/>engine duckdb | spark<br/>hợp đồng staging → clean → load → quality"]
    SYN["hcdw synth-dates →<br/>data/synthetic/application_dates.csv<br/>(mô phỏng)"] -.-> ETL
    ETL --> DW[("hc.duckdb<br/>staging · dw · mart")]
    ING["POST /api/ingest · hcdw ingest"] --> LAND["data/landing<br/>(một thư mục mỗi lô)"]
    LAND --> WK["hcdw worker<br/>backfill | incremental<br/>dựng → chấm (mô hình có sẵn) → quality → công bố"]
    WK --> DW
    WK --> RUNS["data/ops/runs<br/>(nhật ký chạy)"]
    DW --> TR["hcdw train<br/>LightGBM 5-fold OOF + isotonic"]
    TR --> MD["models/<br/>model.pkl · oof_pd.parquet · metrics.json"]
    MD --> SC["hcdw score<br/>PD → hạng điểm; luật → hạng luật;<br/>hạng cuối; chính sách"]
    DW --> SC
    SC --> FACT["dw.fact_risk_assessment<br/>dw.fact_rule_hit"]
    FACT --> DW
  end
  subgraph ON["Serving (hcdw serve)"]
    API["FastAPI /api/*<br/>OLAP · explore · assessment · grades ·<br/>policy · explain · ingest · pipeline<br/>(+ what-if, simulator: chỉ API)"]
    WEB["React SPA<br/>Overview · Analytics · Explorer<br/>Application details · Playground · Pipeline<br/>Tham khảo: Grades & model · Architecture"]
    WEB -->|HTTP JSON| API
  end
  DW -->|chỉ đọc| API
  MD -->|đọc| API
  MD -->|đọc| WK
  RUNS -->|đọc| API
```

Dữ liệu vào kho theo hai đường: `hcdw etl` dựng một lần từ một thư mục nguồn; cửa nạp nhận từng lô và `hcdw worker` dựng, chấm điểm, công bố hoặc từ chối từng lô ([pipeline.md](pipeline.md)). Cả hai đều chọn được engine `duckdb` hoặc `spark` ([engines.md](engines.md)).

**Ba tầng dữ liệu.** Engine nào dựng thì dữ liệu cũng đi qua cùng ba tầng:

- **bronze** là dữ liệu thô đúng như lúc giao;
- **silver** là dữ liệu đã làm sạch và tách theo bảng, chia theo lô;
- **gold** là dữ liệu đã tổng hợp để nuôi mô hình. Mô hình đọc `mart.v_application_wide`.

| Tầng | engine `duckdb`, `storage: warehouse` (`rules: v1` hoặc `v2`) | engine `duckdb`, `storage: lake` (`rules: v2`) | engine `spark` (luôn `storage: lake`, `rules: v2`) |
|---|---|---|---|
| **bronze**: thô, như lúc giao | File nguồn hoặc lô trong `data/landing/`, đọc thẳng, không chép lại. `v2` đọc qua một view bronze tạm, có thêm `_batch_id`, `_source`, `_source_file` | `bronze/<nguồn>/_batch_id=<lô>/` (Parquet), DuckDB ghi | `bronze/<nguồn>/_batch_id=<lô>/` (Parquet), Spark ghi |
| **silver**: đã làm sạch, tách theo bảng, chia theo lô | `staging.<bảng>` trong file kho, mỗi dòng mang `_batch_id`. `v1`: `TRY_CAST`, không có quarantine. `v2`: SQL của `rules.py`, dòng bị từ chối vào `staging.quarantine` | `silver/<bảng>/_batch_id=<lô>/` và `quarantine/<bảng>/_batch_id=<lô>/`, SQL của `rules.py` chạy trong DuckDB | Như cột bên trái, cùng SQL của `rules.py`, chạy bằng `spark.sql` |
| **gold**: tổng hợp để nuôi mô hình | 8 bảng tổng hợp (`staging.agg_*`, `staging.application_calendar`), chạy `src/sql/transform/1*.sql` | `gold/<bảng>/`, cùng file `1*.sql` qua `aggregate_queries` | `gold/<bảng>/`, cùng file `1*.sql` qua `aggregate_queries` |
| **Phục vụ** (chung) | Hợp đồng staging → `clean` (`staging.application_clean`) → `dw.*` (star schema) → `mart.*` (gồm `mart.v_application_wide`), trong file kho DuckDB | Như cột bên trái: `load_contract` nạp silver, quarantine và gold vào `staging.*` của kho, rồi chạy cùng các bước | Như cột bên trái |

Với `rules: v2` và `storage: lake`, hai engine chỉ khác nhau ở bộ máy thực thi: cùng SQL quy tắc (`src/hcdw/rules.py`), cùng SQL tổng hợp (`src/sql/transform/1*.sql`), cùng layout lake (`src/hcdw/lake.py`), cùng kho. Các tầng phục vụ `dw` và `mart` dùng chung cho mọi tổ hợp. Bốn công tắc quyết định tổ hợp: `pipeline.engine` (`duckdb` | `spark`), `pipeline.rules` (`v1` | `v2`), `pipeline.storage` (`warehouse` | `lake`) và `pipeline.mode` (`backfill` | `incremental`). Mặc định v1 là `duckdb` / `v1` / `warehouse` / `backfill`. Preset `v2` là `spark` / `v2` / `lake` / `incremental`. Chi tiết: [engines.md](engines.md#ba-tầng-dữ-liệu).

- `hcdw etl` mất khoảng 15 giây trên dữ liệu thật; `hcdw etl --score` chạy cả ba bước offline (thêm train + chấm điểm), khoảng 1,5 phút.
- Sau `hcdw etl` (không `--score`), hai bảng fact DSS rỗng; KPI về hạng trả NULL và API thẩm định trả 503 cho tới khi chạy `hcdw score`.
- Offline và serving dùng chung `src/dss/features.py`, `grading.py`, `rules.py` (SQL luật lấy từ `configs/settings.yaml`), nên chấm hàng loạt và chấm một hồ sơ cho cùng kết quả.
- `hcdw etl` và `hcdw worker` dựng vào file tạm `hc.duckdb.building` rồi mới thay file kho, nên chạy được khi `hcdw serve` đang mở; API thấy kho mới khi khởi động lại, hoặc ngay khi bật `api.reload_on_publish`. `hcdw score` ghi thẳng vào `hc.duckdb`, nên phải tắt `hcdw serve` trước. Ba lệnh dùng chung khoá `data/ops/pipeline.lock`: chỉ một lệnh ghi kho tại một thời điểm.

**Phạm vi số liệu:** mọi số tổng hợp trên web (Overview, Analytics, Explorer, Playground, Grades & model) tính trên mọi hồ sơ đã chấm (khoản vay lịch sử + hồ sơ mới); chỉ số cần kết quả trả nợ (tỷ lệ vỡ nợ, tỷ lệ của luật, AUC…) chỉ tính trên khoản vay lịch sử. Sơ đồ ở §8. Chi tiết: [kpi_definitions.md](kpi_definitions.md), [dss_design.md](dss_design.md) §7.6b.

**Trang web** (`frontend/src/components/Layout.tsx`):

| Nhóm menu | Trang | Đường dẫn | Nội dung |
|---|---|---|---|
| Menu chính | Overview | `/` | Ô waffle "Out of every 100 applications · Historical loans": khoản vay lịch sử theo quyết định × kết quả, bấm một ô để mở Explorer với nhóm đó. 5 ô KPI "All applications · N" trên mọi hồ sơ đã chấm (tỷ lệ vỡ nợ chỉ trên khoản vay lịch sử), không theo bộ lọc. Segment analysis: một ô "Group by" (13 thuộc tính, mặc định `credit_history_status`, lưu ở `?dim=`) điều khiển biểu đồ Default rate by segment và bảng Segment size. Bấm một cột thì mở Explorer với nhóm đó làm điều kiện lọc |
| Menu chính | Analytics | `/analytics` | Minh hoạ các phép OLAP (BR-03) trên một khối dữ liệu: slice (cố định một chiều ở một giá trị), dice (điều kiện trên từ hai chiều), roll-up / drill-down (lên / xuống cấp năm ↔ quý ↔ tháng, hoặc bớt / thêm chiều), pivot (đổi hàng và cột). Tab **Cube**: thanh lọc dạng chip (slice/dice); Interval Year / Quarter / Month (roll-up / drill-down cho ba biểu đồ theo thời gian); 4 biểu đồ cố định (Applications over time, Default rate over time, Grade mix over time, Default rate by segment); bảng Cube: ▲/▼ roll-up / drill-down theo phân cấp thời gian, × bỏ chiều, + thêm chiều (tối đa 2 chiều hàng, 1 chiều cột), ⇄ pivot, chọn measure, heatmap có tổng phụ. Bấm một ô hoặc một cột thì mở Explorer (drill-through). Trạng thái lưu trên URL (`?state=`). Tab **SQL queries**: 6 truy vấn mẫu (`src/sql/olap/`). Sơ đồ ở §7 |
| Menu chính | Explorer | `/explore` | Trả lời "Rủi ro đang dồn vào phân khúc nào, và chính sách nào sẽ xử lý được?". Bộ lọc dạng chip kiểu Kibana (trường · toán tử · giá trị, lưu trên URL) → chỉ số của nhóm so với mọi hồ sơ (quy mô, tỷ lệ quyết định, rủi ro còn lại, rủi ro đã chặn, kết quả nhóm thẩm định thêm) → danh sách hồ sơ phân trang, chọn cột; bấm dòng để mở Application details |
| Menu chính | Application details | `/applications-details` | Một hồ sơ: ba hạng, đề xuất, hạn mức, SHAP, luật vi phạm, thông tin khách |
| Menu chính | Playground | `/playground` | Mô phỏng chính sách trên mọi hồ sơ đã chấm (tỷ lệ vỡ nợ trên khoản vay lịch sử). Preset Approve C, Loosen, Tighten, Rules off và nút Reset; 5 ô KPI chính (Approval rate, Approved credit, Default rate (approved), Credit at risk (approved), Manual review rate), mỗi ô ghi giá trị hiện hành → mô phỏng; Decision mix (thanh hiện hành so với mô phỏng) kèm Who moves; bảng Policy by grade (ngưỡng PD nhập theo bước 0,5 điểm %, quyết định, hạn mức; cột Loans, Default rate, Credit at risk); thẻ Rules (bật/tắt từng luật; đổi ngưỡng của BR-RF-01, BR-RF-02, BR-RF-03, BR-RF-05; BR-SEG-01 và BR-RF-04 chỉ bật/tắt). Giá trị "hiện hành" luôn là chính sách đang cấu hình (có luật) |
| Menu chính | Pipeline | `/pipeline` | Các lô dữ liệu và từng lần chạy của worker: 4 giai đoạn Ingest → Build → Score → Publish kèm thời gian, hồ sơ của lô với hạng và quyết định, dòng bị cách ly (`rules: v2`), kiểm tra chất lượng. Tự cập nhật vài giây một lần. Chi tiết: [pipeline.md](pipeline.md) |
| Chân sidebar (tham khảo) | Grades & model | `/grades` | Chọn phạm vi All applications / Historical loans / New applications (mặc định All); 2 ô chỉ số (Downgraded by rules, Model AUC); bảng Grade scale (chọn Score / Rule / Final); What drives the score; PD so với tỷ lệ vỡ nợ thực tế |
| Chân sidebar (tham khảo) | Architecture | `/architecture` | Các sơ đồ thiết kế |


**Endpoint DSS và KPI** (hợp đồng chi tiết: [dss_design.md](dss_design.md) §7 và §7.5):

| Endpoint | Dùng cho | Trang web |
|---|---|---|
| `GET /api/meta` | Danh sách chiều, measure, giá trị của từng chiều, phân cấp thời gian, thông tin kho | Mọi trang (tải một lần khi mở app) |
| `GET /api/kpis/summary` | 5 KPI trên mọi hồ sơ đã chấm (tỷ lệ vỡ nợ chỉ trên khoản vay lịch sử), bỏ qua bộ lọc (`mart.kpi_portfolio_summary`) | Overview |
| `GET /api/kpis` | KPI theo bộ lọc, có `total_credit` và `expected_loss` | Chỉ API |
| `GET /api/by/{dim}` | Số hồ sơ, tỷ lệ vỡ nợ và `total_credit` theo chiều (có cả `application_year`, `application_quarter`, `application_month`, xếp theo thời gian) | Overview (Segment analysis, không bộ lọc) |
| `POST /api/analytics/cube` | Khối OLAP: điều kiện slice/dice (cùng mô hình điều kiện với Explorer), tối đa 2 chiều hàng và 1 chiều cột, một measure; GROUPING SETS trả cả tổng phụ và tổng chung | Analytics |
| `GET /api/olap`, `GET /api/olap/{name}` | Danh sách và kết quả các truy vấn SQL mẫu (`src/sql/olap/`) | Analytics (tab SQL queries) |
| `GET /api/pivot` | Bảng pivot theo bộ lọc | Chỉ API |
| `GET /api/explore/fields` | Danh sách trường lọc: nhóm, kiểu (`category`, `number`, `boolean`, `date`), toán tử, giá trị hoặc khoảng min–max; có ngày nộp / ngày kết quả, tháng / quý / năm nộp và số tháng đến kết quả | Explorer |
| `POST /api/explore/metrics` | Chỉ số của nhóm và của mọi hồ sơ (gồm số hồ sơ theo quyết định × kết quả) | Explorer; Overview (ô waffle, nhóm rỗng) |
| `POST /api/explore/applications` | Danh sách hồ sơ của nhóm: phân trang, sắp xếp, chọn cột | Explorer |
| `GET /api/cross` | Như trên, theo hai chiều | Chỉ API |
| `GET /api/assessment/{id}` | PD, ba hạng, đề xuất, hạn mức, SHAP, luật vi phạm, `profile` của hồ sơ (gồm `application_date`, `outcome_date`, `months_to_outcome`) | Application details |
| `GET /api/grades` | Phân bố hạng, tỷ lệ vỡ nợ theo hạng, % bị hạ hạng, chính sách hiện hành; `?scope=all` (mặc định) / `train` / `test` | Grades & model; Playground (ngưỡng và chính sách hiện hành, làm điểm xuất phát cho mô phỏng) |
| `GET /api/rules` | Danh mục luật theo thứ tự cấu hình, kèm thống kê trên khoản vay lịch sử và ngưỡng sửa được (`param`) | Playground (thẻ Rules) |
| `POST /api/policy/simulate` | Xếp hạng lại mọi hồ sơ đã chấm theo ngưỡng / luật / chính sách mới (tỷ lệ vỡ nợ chỉ trên khoản vay lịch sử); KPI của nhóm được duyệt; `transitions` (nhóm hồ sơ đổi hạng / quyết định so với chính sách hiện hành); `rules` | Playground |
| `GET /api/policy/pd-distribution` | Phân bố PD của khoản vay lịch sử theo khoảng 0,5 điểm % (cộng khoảng tràn ≥ 30%) | Chỉ API (cho phân tích) |
| `GET /api/explain/global` | AUC, bảng hiệu chỉnh, SHAP toàn cục (trên khoản vay lịch sử) | Grades & model |
| `POST /api/ingest`, `GET /api/ingest/sources`, `GET /api/ingest[/{batch_id}]`, `GET /api/pipeline/status`, `GET /api/pipeline/runs[/{run_id}]` | Cửa nạp lô dữ liệu, trạng thái lô, worker và nhật ký chạy (hợp đồng: [pipeline.md](pipeline.md)) | Pipeline |
| `POST /api/assessment/what-if` | Sửa vài trường của một hồ sơ rồi chấm lại | Chỉ API |
| `GET /api/simulator/options`, `POST /api/simulator/score` | Chấm một hồ sơ nhập tay | Chỉ API |
| `GET /api/health`, `GET /api/hierarchy`, `GET /api/score-curve`, `GET /api/dti-by-outcome`, `GET /api/bureau/kpis`, `GET /api/bureau/trend`, `GET /api/bureau/by-type` | Kiểm tra sống; phân cấp; đường điểm; DTI theo kết quả; phân tích chéo sang fact bureau (drill-across) | Chỉ API |

## 1. Kiến trúc hệ thống (C4 – container)

Người dùng (quản lý rủi ro, chuyên viên tín dụng) dùng web dashboard; API trả lời từ kho DuckDB và mô hình DSS; ETL dựng kho từ file Kaggle.

![Kiến trúc hệ thống (C4)](diagrams/01_system_architecture.svg)

- Kho là một file DuckDB: lưu theo cột, xử lý vector hoá, không cần chạy server. Nạp lại toàn bộ 2,7 GB CSV mất khoảng 15 giây; `hcdw etl --score` (thêm train + chấm điểm) khoảng 1,5 phút.
- Ngoài 8 file Kaggle còn một nguồn **mô phỏng**: `data/synthetic/application_dates.csv` (ngày nộp hồ sơ, ngày có kết quả), sinh bằng `hcdw synth-dates`.
- Danh mục nguồn nằm ở mục `sources` của `configs/settings.yaml` (tên nguồn, bảng staging, định dạng, cột bắt buộc). `hcdw make-sources` mô phỏng các hệ thống nguồn bằng cùng dữ liệu Kaggle ở dạng CSV, JSON Lines và Parquet; dữ liệu cũng vào được theo lô qua `POST /api/ingest` / `hcdw ingest` ([pipeline.md](pipeline.md)).
- Chỉ API được đọc kho. Trình duyệt không gửi SQL: tên chiều và chỉ số được kiểm tra theo danh sách cho phép, giá trị lọc đi qua tham số.
- MotherDuck là bản sao trên cloud (không bắt buộc) để cả nhóm truy vấn mà không phải tải dữ liệu.

File: [`docs/diagrams/01_system_architecture.svg`](diagrams/01_system_architecture.svg)

## 2. Quy trình ETL

Bảy bước ghi vào file tạm `hc.duckdb.building`; chỉ khi mọi bước chạy xong và mọi kiểm tra chất lượng đạt mới thay kho đang dùng.

![Quy trình ETL](diagrams/02_etl_pipeline.svg)

- Extract đọc file theo đuôi (CSV đọc mọi cột dạng chuỗi; JSON Lines, JSON, Parquet giữ kiểu của file) rồi ép về kiểu khai báo trong `01_staging.sql`: `rules: v1` dùng `TRY_CAST` (giá trị lỗi thành NULL), `rules: v2` dùng quy tắc chung của `src/hcdw/rules.py` (dòng lỗi vào quarantine kèm lý do). Một giá trị lỗi không làm hỏng cả lần nạp 27 triệu dòng.
- Quy tắc làm sạch R1–R10 viết bằng pandas (dễ đọc, có unit test); phần gộp nặng viết bằng SQL (nhanh).
- Cổng chất lượng: 50 kiểm tra, gồm khoá chính, khoá ngoại, đủ số dòng, đối soát tổng tiền giữa staging và fact, kiểm tra nguồn ngày mô phỏng, và các kiểm tra nhất quán của bảng DSS (hạng khớp PD, hạng cuối không tốt hơn hạng điểm...). Khi chạy ETL, bảng DSS còn rỗng nên các kiểm tra DSS đạt mặc nhiên; `hcdw score` chạy lại cả bộ sau khi chấm. Nếu có kiểm tra không đạt, ETL dừng trước bước hoán đổi: xoá file tạm `hc.duckdb.building`, giữ nguyên kho đang dùng, vẫn ghi `dq_report.json` và thoát với mã 1.
- Với `--score`, sau bước hoán đổi kho, ETL chạy tiếp `hcdw train` rồi `hcdw score`.
- Với `pipeline.storage: lake` (engine `spark` luôn luôn; engine `duckdb` khi chọn, cùng `rules: v2`), bước extract và aggregate do data lake bronze → silver → gold làm, rồi DuckDB nạp hợp đồng staging ([engines.md](engines.md)).
- Khi `hcdw worker` dựng kho, bước chấm điểm (mô hình có sẵn, không train lại) chạy trước cổng chất lượng, nên các kiểm tra DSS chạy trên kết quả thật; ở chế độ incremental chỉ bảng tổng hợp và kết quả chấm của khách bị ảnh hưởng được tính lại ([pipeline.md](pipeline.md)).

File: [`docs/diagrams/02_etl_pipeline.svg`](diagrams/02_etl_pipeline.svg)

## 3. Star schema (fact constellation)

Hai bảng fact chính (hồ sơ vay, khoản vay bureau) dùng chung dimension khách hàng và thời gian, nên có thể phân tích chéo (drill-across) từ hồ sơ vay sang khoản vay bureau.

![Star schema](diagrams/03_star_schema.svg)

- Grain: một hồ sơ vay (`SK_ID_CURR`) và một khoản tín dụng bureau (`SK_ID_BUREAU`).
- `dim_credit_history` là mini-dimension: hàng chục triệu dòng lịch sử gộp thành khoảng 200 hồ sơ đã chia bucket.
- `dim_bureau_category` là junk dimension. `dim_time` là role-playing dimension trên cả hai fact: ngày nộp / ngày có kết quả (`application_date_key`, `outcome_date_key`, ngày mô phỏng) trên fact hồ sơ vay, ngày mở / ngày tất toán trên fact bureau.
- Phần DSS: `dim_risk_grade`, `dim_rule`, `fact_risk_assessment` (1:1 với hồ sơ vay) và `fact_rule_hit` (một dòng mỗi luật vi phạm). Mô tả chi tiết ở [star_schema.md](star_schema.md) §7.

File: [`docs/diagrams/03_star_schema.svg`](diagrams/03_star_schema.svg)

## 4. Data lineage

Mỗi bảng trong kho đến từ đâu: từ file Kaggle qua staging, bảng gộp, tới bảng của star schema.

![Data lineage](diagrams/04_data_lineage.svg)

- Các bảng con (1..N dòng mỗi khách) được gộp thành một hồ sơ tín dụng mỗi khách trước khi vào dimension.
- Nguồn mô phỏng `application_dates.csv` → `staging.application_dates` → `staging.application_calendar` (độ lệch ngày so với ngày mốc) → `dim_time` và khoá ngày nộp / ngày có kết quả của `fact_loan_application`. Ngày mở / tất toán của khoản bureau cũng tính lệch theo ngày nộp hồ sơ.
- Bảng DSS: `dim_risk_grade`, `dim_rule` lấy từ `configs/settings.yaml`; `fact_risk_assessment`, `fact_rule_hit` do `hcdw score` hoặc `hcdw worker` ghi từ mô hình và `mart.v_application_wide`.
- `fact_bureau_credit` giữ grain của bureau và nối về `dim_customer` để phân tích chéo.

File: [`docs/diagrams/04_data_lineage.svg`](diagrams/04_data_lineage.svg)

## 5. Luồng một truy vấn OLAP

Điều gì xảy ra khi người dùng đổi khối dữ liệu trên trang Analytics: trạng thái trên URL → `POST /api/analytics/cube` → kiểm tra theo danh sách cho phép → một câu SQL GROUPING SETS → vẽ lại.

![Luồng một truy vấn OLAP](diagrams/05_request_flow.svg)

- Người dùng thêm một chip lọc (slice/dice) hoặc bấm Interval, ▲/▼, ×, + hay ⇄. Trạng thái (điều kiện, interval, hàng, cột, measure) ghi vào `?state=` nên chia sẻ được bằng link; trang gửi song song 5 yêu cầu (4 biểu đồ + bảng Cube).
- API kiểm tra body bằng pydantic (sai kiểu → 422), rồi `cube.py` kiểm tra tên chiều và measure theo danh sách cho phép, tối đa 2 chiều hàng và 1 chiều cột, không lặp chiều (sai → 400). Giá trị lọc đi qua tham số.
- Một câu SQL `WHERE application_id IN (nhóm) GROUP BY GROUPING SETS (...)` trên `mart.v_application_wide` trả ô, tổng phụ và tổng chung (null = mức tổng, "(missing)" = giá trị NULL thật). Bấm một ô thì mở Explorer với nhóm đó (drill-through).
- Cube không cache; các truy vấn khác của API (Overview, Grades, Rules, SQL queries, Explorer `book`) được nhớ bằng `lru_cache`, vì API đọc một bản kho cố định: mặc định tới khi khởi động lại `hcdw serve`; khi bật `api.reload_on_publish`, API mở lại kho và xoá cache mỗi khi có bản mới được công bố. Mỗi truy vấn cube mất khoảng 15–60 ms trên 356 nghìn hồ sơ.

File: [`docs/diagrams/05_request_flow.svg`](diagrams/05_request_flow.svg)

## 6. Luồng hệ hỗ trợ quyết định (DSS)

DSS xếp mỗi hồ sơ vào thang A–E và gắn một chính sách, kèm giải thích.

![Luồng DSS](diagrams/06_dss_flow.svg)

| Bước | Nội dung |
|---|---|
| Hạng điểm | Mô hình LightGBM cho PD đã hiệu chỉnh (isotonic), quy về A–E theo ngưỡng 1% / 7% / 13% / 20% |
| Hạng luật | Hạng xấu nhất trong các luật vi phạm: luật phân khúc `BR-SEG-01` và luật nghiệp vụ `BR-RF-01..05` |
| Hạng cuối | Hạng xấu hơn trong hai hạng. Luật chỉ hạ hạng, không nâng |
| Chính sách | A, B: Approve · C, D: Manual review · E: Reject; hạn mức 8/6/4/3/0 lần thu nhập |
| Giải thích | SHAP 3–5 yếu tố mỗi chiều, danh sách luật vi phạm, câu tóm tắt hạ hạng |

- Mô hình train trên kho (`mart.v_application_wide`), không đọc file gốc, nên dashboard và mô hình thấy cùng một dữ liệu.
- Hồ sơ train dùng PD out-of-fold, nên thang hạng không đẹp giả do rò rỉ nhãn.
- Chi tiết thiết kế và số liệu thực đo: [dss_design.md](dss_design.md) (§9).

File: [`docs/diagrams/06_dss_flow.svg`](diagrams/06_dss_flow.svg)

## 7. Analytics: OLAP → giao diện

Mỗi phép OLAP ứng với một nút trên trang Analytics, một trường trong body của `POST /api/analytics/cube` và một phần của câu SQL.

![Analytics: OLAP → giao diện](diagrams/07_analytics_olap.svg)

| Phép OLAP | Trên giao diện | Trường trong yêu cầu | SQL |
|---|---|---|---|
| Slice / dice | Chip trên thanh lọc | `conditions[]` | `WHERE … IN (nhóm)`, giá trị qua tham số |
| Roll-up / drill-down | Interval Year / Quarter / Month; ▲/▼ trên chip chiều (năm → quý → tháng); × bỏ chiều; + thêm chiều | các mức trong `rows[]` | Tiền tố của GROUPING SETS = tổng phụ |
| Pivot | ⇄ | đổi `rows` và `cols` | — |
| Measure | Ô chọn Measure | `measure` (danh sách `MEASURES`; Default rate chỉ trên khoản vay lịch sử) | — |
| Drill-through | Bấm một ô hoặc một cột | — | Mở Explorer với các điều kiện tương ứng |

- 4 biểu đồ cố định: Applications over time (số hồ sơ theo quyết định), Default rate over time, Grade mix over time (tỷ trọng hạng cuối, 100%), Default rate by segment (chọn chiều bằng "Split by").
- Tab SQL queries: 6 truy vấn mẫu (01 Roll-up, 02 Cube, 03 Drill-down, 04 Slice, dice & pivot, 05 Time roll-up trên bureau, 06 Ranking) qua `GET /api/olap/{name}`.
- Code: `frontend/src/pages/Analytics.tsx`, `src/hcdw/api/cube.py`.

File: [`docs/diagrams/07_analytics_olap.svg`](diagrams/07_analytics_olap.svg)

## 8. Phạm vi KPI

Hai tập hồ sơ: mọi hồ sơ đã chấm (356.255) = khoản vay lịch sử (307.511, tập train, có kết quả trả nợ) + hồ sơ mới (48.744, tập test, chưa có kết quả).

![Phạm vi KPI](diagrams/08_kpi_scope.svg)

- Tính trên mọi hồ sơ đã chấm: số hồ sơ, tỷ lệ quyết định, dư nợ cấp mới (Total credit), dư nợ chịu rủi ro (Credit at risk), cơ cấu hạng, PD trung bình, SM-5, cột "Loans hit" của luật.
- Chỉ tính trên khoản vay lịch sử: tỷ lệ vỡ nợ, tỷ lệ vỡ nợ của nhóm được duyệt (SM-2), tỷ lệ của luật, AUC, phân bố kết quả và ô waffle.
- Dòng thời gian: khoản vay lịch sử nộp từ 2015-06 đến 2017-05, kết quả muộn nhất 2018-05-17; hồ sơ mới nộp từ 2017-05 đến 2018-05-17 và chưa có kết quả, nên biểu đồ Default rate over time dừng ở khoảng 2017-05.
- Theo trang: Overview (waffle: khoản vay lịch sử; ô KPI: mọi hồ sơ, tỷ lệ vỡ nợ trên khoản vay lịch sử), Analytics và Explorer (mọi hồ sơ; measure Default rate chỉ trên khoản vay lịch sử), Playground (KPI của nhóm được duyệt trong mọi hồ sơ; tỷ lệ vỡ nợ trên khoản vay lịch sử), Grades & model (chọn phạm vi, mặc định All applications).
- Định nghĩa từng KPI: [kpi_definitions.md](kpi_definitions.md); quy tắc phạm vi: [dss_design.md](dss_design.md) §7.6b.

File: [`docs/diagrams/08_kpi_scope.svg`](diagrams/08_kpi_scope.svg)

## Công nghệ

| Tầng | Công nghệ |
|---|---|
| Lưu trữ & OLAP | DuckDB (file local) · MotherDuck (bản cloud, không bắt buộc) |
| ETL | Python 3.11+ · pandas · DuckDB SQL · PySpark 3.5 (engine `spark`, cần Java 17) · pyarrow · CLI Typer (`hcdw`) |
| Nạp dữ liệu | Cửa nạp `POST /api/ingest` (FastAPI, python-multipart) · `hcdw worker` (khoá file, nhật ký JSON) |
| Backend | FastAPI · Uvicorn · SQL có kiểm tra tên, giá trị qua tham số; `lru_cache` cho truy vấn của Overview, Grades, Rules, SQL queries và Explorer `book` (cube không cache) |
| Frontend | React 18 · TypeScript · Tailwind CSS (design system màu teal) · Recharts · sơ đồ SVG vẽ tay |
| Hỗ trợ quyết định | LightGBM (5-fold OOF) · scikit-learn (isotonic) · SHAP từ LightGBM · luật trong `configs/settings.yaml` |
| Kiểm thử | pytest (ETL, API, DSS, hai engine, worker, incremental, Source Simulator) · báo cáo chất lượng mỗi lần chạy · Source Simulator (Streamlit, công cụ riêng) |
