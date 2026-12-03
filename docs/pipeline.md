# Cửa nạp dữ liệu, worker và trang Pipeline

Dữ liệu vào kho theo lô. Một hệ thống nguồn gửi file tới **cửa nạp**. Cửa nạp cất file thành một lô trong **landing**. **Worker** dựng kho từ các lô, chấm điểm, kiểm tra chất lượng rồi công bố kho mới; trang **Pipeline** trên web cho thấy từng lần chạy.

Hệ thống không phân biệt dữ liệu thật với dữ liệu thử: mọi lô đi qua cùng một cửa và cùng các bước.

```mermaid
flowchart LR
  S["Hệ thống nguồn"] -->|"POST /api/ingest"| L["landing: lô + manifest"]
  F["File thả vào"] -->|"hcdw ingest"| L
  L --> W["hcdw worker"]
  W --> P["engine duckdb hoặc spark: hợp đồng → clean → load → chấm điểm → quality"]
  P -->|đạt| K["công bố hc.duckdb"]
  P -->|không đạt| R["lô bị từ chối, giữ kho cũ"]
  W --> N["nhật ký chạy: data/ops/runs"]
  N --> UI["trang Pipeline"]
  K --> API["API + web"]
```

## Cửa nạp

| Cách gửi | Dùng khi |
|---|---|
| `POST /api/ingest` | Hệ thống nguồn gửi qua HTTP. Multipart, mỗi file là một phần, **tên trường là tên nguồn** (ví dụ `application`, `bureau`) |
| `hcdw ingest <file hoặc thư mục>...` | Nguồn thả file. Thư mục được tìm đủ mọi nguồn của danh mục (theo tên nguồn, rồi tên Kaggle). File lẻ nhận tên nguồn từ tên file, hoặc từ `--source` |

Ví dụ gửi một hồ sơ mới kèm dòng ngày của nó:

```bash
curl -F application=@new_application.jsonl -F application_dates=@dates.csv http://127.0.0.1:8000/api/ingest
```

Hợp đồng dữ liệu cho hệ thống nguồn: `GET /api/ingest/sources`. Mỗi nguồn có các cột warehouse biết kèm kiểu, cột bắt buộc, định dạng khuyến nghị, các đuôi file nhận được, và quy tắc `TARGET` (bắt buộc với khoản vay lịch sử, cấm với hồ sơ mới). Tên cột không phân biệt hoa thường; cột lạ bị bỏ qua.

Cửa nạp chỉ kiểm tra từng file. Cả lần gửi bị từ chối (HTTP 422, không tạo lô) khi có một file:

- thuộc nguồn không có trong danh mục;
- có đuôi không hỗ trợ (nhận `.csv`, `.csv.gz`, `.jsonl`, `.ndjson`, `.json`, `.parquet`);
- không đọc được theo định dạng của đuôi;
- thiếu cột bắt buộc (`keys` của nguồn);
- không có dòng nào.

Giới hạn dung lượng một lần gửi là `ingest.max_upload_mb` (HTTP 413 nếu vượt); request phải khai `Content-Length` (HTTP 411 nếu thiếu), vì cửa nạp phải biết dung lượng trước khi nhận. Request từ trình duyệt có header `Origin` khác host của API bị từ chối (HTTP 403), để một trang web khác đang mở không gửi lô vào được; hệ thống nguồn (curl, httpx, Source Simulator) không gửi `Origin`. Kiểm tra từng dòng (khoá trống, `TARGET`, trùng mã) là việc của engine.

## Landing và trạng thái lô

```
data/landing/<batch_id>/<nguồn>.<đuôi>     file đã nhận, đặt lại tên theo nguồn
data/landing/<batch_id>/manifest.json      nguồn, số dòng, tên file lúc gửi, trạng thái, lịch sử trạng thái
```

`batch_id` có dạng `bYYYYMMDDTHHMMSSffffffZ-xxxxxx` (giờ UTC đến micro giây), nên sắp theo tên là sắp theo thứ tự đến. Xem lô qua `GET /api/ingest` và `GET /api/ingest/{batch_id}`.

| Trạng thái | Nghĩa |
|---|---|
| `received` | Đã nhận, chờ worker |
| `processing` | Worker đang xử lý |
| `published` | Kho dựng có lô này đã được công bố |
| `rejected` | Không dựng được kho với lô này; lô bị bỏ qua ở mọi lần chạy sau. Lý do nằm trong `reason` |

## Worker

`hcdw worker` là tiến trình riêng, xem landing mỗi `worker.poll_seconds` giây. Tuỳ chọn: `--once` xử lý hết lô đang chờ rồi dừng; `--engine`, `--mode` chọn engine và chế độ cho tiến trình này (mặc định lấy từ `pipeline`); `--profile v2` dùng preset; `--poll` đổi khoảng thời gian xem landing. Quy tắc dữ liệu và nơi dựng hợp đồng lấy từ `pipeline.rules` / `pipeline.storage` (hoặc `HCDW_RULES` / `HCDW_STORAGE`); một tổ hợp không dựng được (engine `duckdb`, `storage: lake`, `rules: v1`) làm worker dừng ngay khi khởi động, kèm lý do.

Với lô `received` cũ nhất, worker:

1. dựng kho bằng engine trong `pipeline.engine`, theo chế độ trong `pipeline.mode` (xem [Hai chế độ](#hai-chế-độ-backfill-và-incremental)): **backfill** dựng từ mọi lô `published` cộng lô này; **incremental** thêm riêng lô này vào kho đang công bố;
2. chấm mọi hồ sơ bằng mô hình có sẵn trong `models/` (không train lại; không có mô hình thì kho được công bố mà chưa chấm, nhật ký ghi rõ);
3. chạy kiểm tra chất lượng: đạt thì công bố `hc.duckdb` và đánh dấu lô `published`; không đạt thì bỏ bản dựng, giữ kho cũ, đánh dấu lô `rejected`.

Kho công bố tự ghi cách nó được dựng trong `meta.build_info` (engine, chế độ, `rules`, nơi dựng staging, contract hash, các lô nó giữ), và mỗi dòng staging thô mang lô đã giao nó (`_batch_id`) cùng nguồn (`_source`); xem [star_schema.md](star_schema.md#8-bảng-meta-và-cột-lineage).

Mỗi lần chỉ xử lý một lô, nên lô nào làm hỏng bản dựng thì lô đó bị từ chối. Lô đầu tiên phải có khoản vay lịch sử (`application_history`).

Dữ liệu lỗi được xử lý theo `pipeline.rules` ([engines.md](engines.md#quy-tắc-dữ-liệu-pipelinerules)):

| | `rules: v1` (engine `duckdb`, mặc định) | `rules: v2` (engine `spark`; engine `duckdb` khi chọn) |
|---|---|---|
| Hồ sơ trùng `SK_ID_CURR` với hồ sơ đã có | Khoá chính chặn ở bước load, cả lô bị từ chối | Dòng trùng vào quarantine (`duplicate_application_id`), phần còn lại được công bố |
| Dòng lỗi khác | Giá trị sai kiểu thành NULL | Vào quarantine kèm lý do |

Với `rules: v2`, bản giao đầu tiên luôn thắng, nên dựng lại từ các lô (backfill) cho cùng quyết định như lúc mỗi lô được công bố.

**Đổi sang `rules: v1` giữa chừng.** Lô đã công bố theo quy tắc chung có thể còn chứa dòng đã bị cách ly. Khi engine `duckdb` với `rules: v1` dựng lại từ các lô, phần lớn quyết định đó được giữ: trong lô *đã công bố*, các dòng sau bị bỏ qua: cột khoá trống, `TARGET` trái quy tắc của nguồn, hồ sơ (`application`, `application_dates`) hoặc khoản bureau (`SK_ID_BUREAU`) lặp lại một lô trước (bản giao đầu tiên được giữ). Dòng lịch sử giống hệt nhau (`duplicate_row`) vẫn được nạp, như `rules: v1` vẫn làm. Dòng của lô *mới* vẫn nạp nguyên như cũ, nên lô mới lặp lại một hồ sơ vẫn bị từ chối.

Nếu lỗi do máy chứ không do dữ liệu (thiếu Java cho engine `spark`, JVM của Spark chết, hết bộ nhớ hoặc đĩa, lỗi đọc ghi hoặc lỗi nội bộ của DuckDB, file kho bị tiến trình khác giữ), lần chạy ghi `failed` và lô quay về `received` để thử lại ở lần sau; sau 3 lần (`MAX_ATTEMPTS`) lô bị từ chối với lý do "gave up after 3 attempts", để một lô không chặn hàng đợi mãi. Sau lỗi ở engine `spark`, lần chạy sau mở phiên Spark mới. Dù các bước sau khi dựng (đọc dòng mẫu, ghi nhật ký) có lỗi, nhật ký chạy và trạng thái lô vẫn luôn được ghi; một lần chạy lỗi không làm worker dừng.

Mỗi lúc chỉ chạy được một `hcdw worker` (worker mới báo lỗi nếu heartbeat cho thấy một worker khác đang chạy). Khi khởi động, worker xoá thư mục tạm của các lần gửi bị ngắt giữa chừng (cũ hơn 1 giờ).

`hcdw worker`, `hcdw etl` và `hcdw score` dùng chung khoá `data/ops/pipeline.lock`, nên chỉ một tiến trình ghi kho tại một thời điểm. `hcdw etl` và `hcdw score` báo lỗi ngay nếu một lệnh khác đang ghi kho.

Lô đầu tiên trên dữ liệu thật:

```bash
hcdw ingest data/raw data/synthetic   # hoặc: hcdw make-sources rồi hcdw ingest data/sources
hcdw worker
```

## Hai chế độ: backfill và incremental

| `pipeline.mode` | Worker làm gì với lô mới |
|---|---|
| `backfill` (mặc định) | Dựng lại toàn bộ từ mọi lô đã công bố cộng lô mới, rồi chấm lại mọi hồ sơ |
| `incremental` | Thêm lô mới vào những gì kho đang công bố giữ, chỉ tính lại phần lô đó chạm tới |

Chọn bằng `pipeline.mode`, biến `HCDW_MODE` hoặc `hcdw worker --mode incremental`. `hcdw etl` luôn dựng lại toàn bộ.

Một lần chạy incremental (`src/hcdw/incremental.py`):

1. **Khách bị ảnh hưởng:** mọi `SK_ID_CURR` trong lô; dòng `bureau_balance` tìm ra khách của nó qua `bureau` (`SK_ID_BUREAU`).
2. **Thêm lô vào trạng thái của engine và tính lại bảng tổng hợp của riêng nhóm khách đó**, rồi ghép vào theo khoá (`agg_bureau_balance` theo `SK_ID_BUREAU`, các bảng khác theo `SK_ID_CURR`). Phép tính vẫn là các file `src/sql/transform/1*.sql`, chạy trên dữ liệu đã lọc theo nhóm khách. Mọi bảng tổng hợp đều tính theo từng khách (hoặc từng khoản bureau), nên kết quả bằng đúng backfill.

   | `storage` | Trạng thái | Thêm lô |
   |---|---|---|
   | `warehouse` (engine `duckdb`) | Các bảng `staging.*` của kho đang công bố (chép sang bản dựng mới) | `rules: v1`: nối dòng vào staging, lỗi xử lý như backfill. `rules: v2`: kiểm tra lô mới với chính nó và với các dòng staging cùng khoá (dòng cũ xếp trước), nối dòng được nhận vào staging và dòng bị từ chối vào `staging.quarantine` |
   | `lake` (engine `spark`, hoặc `duckdb` với `rules: v2`) | Data lake: các lô đã commit (`_commits.json`) | Thêm một thư mục `_batch_id=<lô>` vào bronze; silver kiểm tra lô mới với chính nó và với các dòng silver cùng khoá, rồi ghi dòng được nhận vào `silver/<bảng>/_batch_id=<lô>/` và dòng bị từ chối vào `quarantine/<bảng>/_batch_id=<lô>/`; gold được tính lại cho nhóm khách, ghép vào theo khoá và chỉ thay vào khi mọi bảng đã ghi xong (gold đã commit được giữ lại ở `gold_prev/`). Cả hai engine làm cùng các bước này, với cùng SQL, trên cùng lake |

3. `clean` và `load` chạy đầy đủ trên hợp đồng.
4. **Chấm điểm:** chép kết quả chấm của mọi hồ sơ khác từ kho đang công bố, chỉ chấm lại hồ sơ bị ảnh hưởng. Chấm lại tất cả khi lô làm đổi thứ mà mọi hạng đều phụ thuộc: lô có khoản vay lịch sử, lô thêm lịch sử cho khách có khoản vay lịch sử (tỷ lệ vỡ nợ của phân khúc và của luật tính trên các khoản vay này), hoặc trần thu nhập dịch chuyển; hoặc khi kho đang công bố chưa được chấm. Nhật ký ghi `scope` (`affected` / `all`) và lý do.
5. Kiểm tra chất lượng rồi công bố, như backfill.

**Commit của lake** (`storage: lake`, `src/hcdw/lake.py`). Lần chạy ghi partition của lô thẳng vào lake, nhưng partition chỉ thuộc về lake khi lô được commit: file `<lake>/_commits.json` liệt kê các lô đã commit, ghi một lần, nguyên khối (người đọc thấy danh sách cũ hoặc mới, không bao giờ một nửa).

- **Công bố → commit.** Sau khi thay kho, worker ghi `state.json` rồi commit lô (lần chạy backfill: commit mọi lô nó đã dựng), rồi mới đánh dấu lô `published` trong landing.
- **Từ chối hoặc lỗi → rollback.** Worker đọc quarantine của lô cho nhật ký, rồi xoá đúng partition của lô đó ở bronze, silver và quarantine, và đưa gold về bản đã commit. Lake lại đúng bằng các lô đã commit, nên lần sau vẫn chạy incremental. Lần chạy backfill bị từ chối thì khác: backfill đã xoá lake và làm rỗng `_commits.json` từ đầu, nên lần sau là backfill.
- **Gold.** Gold tính theo khách, không theo lô, nên không xoá theo partition được. Lần chạy incremental ghi gold mới vào `gold_next/`, chuyển gold đã commit sang `gold_prev/` (kèm `gold_prev/_batch.json` ghi lô đã đẩy nó ra), rồi đưa gold mới vào `gold/`. Commit xoá `gold_prev/`; rollback đưa nó về `gold/`.
- **Worker chết giữa chừng.** Mỗi bước để lại một trạng thái mà lần chạy sau xử lý được:
  - chết khi đang ghi lake (bronze, silver, gold, lúc đổi gold): lô chưa được commit. Trước mỗi lần chạy incremental trên lake, worker gọi `recover`: xoá mọi partition của lô chưa commit, đưa `gold_prev/` về từng bảng một (bảng đã đưa về hoặc chưa bị chuyển đi thì giữ nguyên), rồi chạy lại lô đó. Nhật ký ghi các lô đã gỡ ở `lake_recovered`;
  - chết sau khi thay kho nhưng trước commit, hoặc sau commit nhưng trước khi đánh dấu lô `published`: lô đã commit, lô đã công bố và `state.json` không còn khớp nhau, nên lần sau là backfill (dựng lại lake);
  - chết sau khi ghi `_commits.json` nhưng trước khi xoá `gold_prev/`: `gold_prev/_batch.json` chỉ một lô đã commit, nên `gold_prev/` bị xoá chứ không được đưa về.

**Khi nào incremental chạy thành backfill.** Sau mỗi lần công bố, worker ghi `data/ops/state.json`: engine, `storage`, các lô, dấu file của kho, đường dẫn lake, dấu của mô hình và cấu hình chấm điểm. Lần chạy incremental chỉ dựng tiếp khi những điều đó còn đúng; nếu không, worker chạy backfill và ghi lý do vào `mode_note` của nhật ký:

- chưa có lô nào được công bố;
- `storage: warehouse`: kho đang công bố do engine khác dựng;
- kho đang công bố được dựng với `storage` khác (trạng thái để dựng tiếp nằm ở chỗ khác: file kho hay lake);
- kho không giữ đúng các lô đã công bố, hoặc file kho bị thay ngoài worker (ví dụ `hcdw etl`);
- `storage: lake`: kho được dựng từ lake khác, hoặc các lô đã commit của lake không đúng bằng các lô đã công bố. `hcdw etl --storage lake` (dựng từ thư mục, ngoài worker) làm rỗng `_commits.json` khi bắt đầu và commit lô `backfill` của nó khi xong, nên worker không bao giờ dựng tiếp trên lake đó;
- mô hình (`models/model.pkl`), cấu hình `dss` / `cleaning` / `sources`, `rules` hiệu lực, mã của `src/hcdw/rules.py` hoặc các file SQL đã đổi kể từ lần công bố cuối (dựng tiếp sẽ trộn hai phiên bản).

**Đổi engine trên cùng lake.** Với `storage: lake`, trạng thái để dựng tiếp nằm trong lake, và lake giống nhau dù engine nào ghi ([engines.md](engines.md#data-lake)). Vì vậy đổi engine (ví dụ lô 1 bằng `spark`, lô 2 bằng `duckdb` với `rules: v2`, lô 3 lại bằng `spark`) vẫn chạy incremental, và kết quả bằng backfill của mọi lô. Đổi `storage` thì lần sau chạy backfill.

Lô bị từ chối với `storage: warehouse` không làm mất trạng thái, vì kho đang công bố không bị đụng tới; với `storage: lake` lô đó bị rollback như trên.

**Trần thu nhập** (`cleaning.income_cap_basis`): thu nhập bị chặn ở phân vị `income_outlier_quantile`, tính trên mọi hồ sơ (`all`, mặc định) hoặc chỉ trên khoản vay lịch sử (`train`). Với `all`, một lô mới có thể làm trần dịch chuyển, khi đó lần chạy incremental chấm lại mọi hồ sơ (kết quả vẫn bằng backfill). Với `train`, trần chỉ đổi khi có khoản vay lịch sử mới.

**Preset `v2`** (`HCDW_PROFILE=v2`, `hcdw worker --profile v2`, `hcdw serve --profile v2`): engine `spark`, chế độ `incremental`, `rules: v2`, `storage: lake`, `api.reload_on_publish: true`, `income_cap_basis: train`. Biến `HCDW_ENGINE`, `HCDW_MODE`, `HCDW_RULES`, `HCDW_STORAGE`, `HCDW_RELOAD_ON_PUBLISH` vẫn được ưu tiên hơn preset; ví dụ `HCDW_PROFILE=v2 HCDW_ENGINE=duckdb` chạy engine `duckdb` trên cùng lake với cùng quy tắc.

**Đối chiếu:** `hcdw parity --incremental --engine <engine> --source raw` gửi cùng hai lô (phần lớn dữ liệu, rồi một mẫu hồ sơ mới kèm lịch sử, tỷ lệ `--share`) qua worker hai lần, một lần backfill và một lần incremental, rồi so hai kho: mọi bảng staging (cả quarantine khi `rules: v2`) và mọi bảng `dw`, kể cả kết quả chấm và luật vi phạm ([engines.md](engines.md#đối-chiếu-hcdw-parity)).

## Nhật ký chạy

Mỗi lần chạy ghi một file `data/ops/runs/<run_id>.json`:

| Mục | Nội dung |
|---|---|
| `status`, `reason` | `published`, `rejected` hoặc `failed`, kèm lý do |
| `mode`, `mode_note` | Chế độ đã chạy; lý do nếu incremental phải chạy thành backfill |
| `rules` | Quy tắc dữ liệu hiệu lực (`v1` / `v2`) |
| `storage` | Nơi dựng hợp đồng staging (`warehouse` / `lake`) |
| `affected` | Incremental: số khách và số khoản bureau bị ảnh hưởng |
| `lake_recovered` | `storage: lake`, incremental: các lô chưa commit mà một lần chạy chết giữa chừng để lại, đã bị gỡ khỏi lake trước khi dựng (chỉ có khi có) |
| `batches` | Các lô đã dựng vào kho ở lần chạy này |
| `delivered` | Số dòng của từng file trong lô |
| `stages` | Thời gian từng chặng (`extract`, `clean`, `aggregate`, `load`, `score`, `quality`; `storage: lake` có `lake_bronze`, `lake_silver`, `lake_gold`, `contract`, engine `spark` thêm `lake_spark_start`; incremental có thêm `affected`, và `copy` khi `storage: warehouse`) |
| `counts` | Số dòng sau từng chặng |
| `scoring` | Số hồ sơ đã chấm, phạm vi (`affected` / `all`) và lý do, số kết quả chép từ kho cũ, tỷ lệ quyết định; hoặc lý do chưa chấm |
| `quality` | Kết quả mọi phép kiểm tra chất lượng |
| `quarantine` | `rules: v2`: dòng của lô này bị cách ly, đếm theo bảng và lý do, kèm dòng mẫu (giá trị như lúc nhận, `_reason`, `_source`, `_source_file`). Với `storage: warehouse` mục này chỉ có khi lô được công bố, vì bản dựng bị từ chối bị bỏ; với `storage: lake` nó được đọc từ lake (trước khi lô bị từ chối được rollback) |
| `samples` | Trước: vài dòng đầu của mỗi file đã gửi. Sau (khi công bố): các hồ sơ của lô trong kho, kết quả chấm và luật vi phạm |

Số dòng mẫu là `worker.sample_rows`. Đọc qua `GET /api/pipeline/runs` (mới nhất trước) và `GET /api/pipeline/runs/{run_id}`. `GET /api/pipeline/status` trả engine và chế độ của worker đang chạy (lấy từ heartbeat `data/ops/worker.json`; khi không có worker thì lấy từ cấu hình), `configured` (giá trị trong cấu hình), `income_cap_basis`, `reload_on_publish`, số lô theo trạng thái và heartbeat của worker.

## Trang Pipeline

Trang `/pipeline` của web app tự cập nhật vài giây một lần.

- **Góc phải:** worker đang chạy hay không, engine và chế độ của worker đang chạy (`GET /api/pipeline/status` lấy từ heartbeat; `configured` là giá trị trong cấu hình).
- **Bên trái:** danh sách lô. Lô đang chờ hoặc đang xử lý nằm trên cùng; mỗi lần chạy có giờ, chế độ, engine, nguồn gửi, số dòng, thời gian, và lý do khi bị từ chối.
- **Bên phải, lô được chọn:**
  - 4 giai đoạn **Ingest → Build → Score → Publish**, mỗi giai đoạn có thời gian và phần việc thật của nó: Ingest ghi số dòng đã đọc (backfill: mọi lô; incremental: dòng mới và số khách bị ảnh hưởng), Build ghi số hồ sơ dựng lại (incremental: bảng tổng hợp của khách bị ảnh hưởng, tầng `dw` dựng lại), Score ghi số hồ sơ được chấm và phạm vi, Publish ghi số kiểm tra đạt; giai đoạn dừng lại được tô đỏ; một thanh thời gian chia theo từng chặng;
  - **Outcome:** mỗi hồ sơ của lô với hạng cuối, quyết định, PD, hạn mức, luật vi phạm và liên kết tới Application details;
  - dòng bị cách ly (`rules: v2`);
  - tab **Delivered** (vài dòng đầu của mỗi file như lúc gửi), **In the warehouse** (kết quả chấm, luật vi phạm, hàng của hồ sơ trong `mart.v_application_wide`), **Quality** (kiểm tra không đạt, và toàn bộ kiểm tra).

## API thấy kho mới

Mặc định (`api.reload_on_publish: false`) API giữ kho đã mở cho tới khi khởi động lại `hcdw serve`. Bật `api.reload_on_publish: true` (hoặc `hcdw serve --reload-on-publish`, hoặc biến `HCDW_RELOAD_ON_PUBLISH=true`) thì trước mỗi request API kiểm tra file kho; khi có bản mới, API mở lại kho và xoá cache. Trình duyệt vẫn giữ số đã tải cho tới khi tải lại trang.
