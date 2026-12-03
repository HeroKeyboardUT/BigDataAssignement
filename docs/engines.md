# Engine xử lý: DuckDB và Spark

Kho dữ liệu có hai engine dựng **hợp đồng staging**: `duckdb` và `spark`. Mọi bước sau hợp đồng (làm sạch, nạp kho, kiểm tra chất lượng, DSS, API, web) chạy giống nhau với cả hai engine.

## Ba tầng dữ liệu

Cả hai engine theo cùng ba tầng:

- **bronze** là dữ liệu thô đúng như lúc giao;
- **silver** là dữ liệu đã làm sạch và tách theo bảng, chia theo lô;
- **gold** là dữ liệu đã tổng hợp để nuôi mô hình. Mô hình đọc `mart.v_application_wide`, view dựng từ gold và hồ sơ đã làm sạch.

Bảng dưới ghi mỗi tầng nằm ở đâu và do gì tạo ra, theo `pipeline.engine` và `pipeline.storage`.

| Tầng | engine `duckdb`, `storage: warehouse` (`rules: v1` hoặc `v2`) | engine `duckdb`, `storage: lake` (`rules: v2`) | engine `spark` (luôn `storage: lake`, `rules: v2`) |
|---|---|---|---|
| **bronze**: thô, như lúc giao | File nguồn hoặc lô trong `data/landing/`, đọc thẳng, không chép lại. `v2` đọc qua một view bronze tạm, có thêm `_batch_id`, `_source`, `_source_file` | `bronze/<nguồn>/_batch_id=<lô>/` (Parquet), DuckDB ghi | `bronze/<nguồn>/_batch_id=<lô>/` (Parquet), Spark ghi |
| **silver**: đã làm sạch, tách theo bảng, chia theo lô | `staging.<bảng>` trong file kho, mỗi dòng mang `_batch_id`. `v1`: `TRY_CAST`, không có quarantine. `v2`: SQL của `rules.py`, dòng bị từ chối vào `staging.quarantine` | `silver/<bảng>/_batch_id=<lô>/` và `quarantine/<bảng>/_batch_id=<lô>/`, SQL của `rules.py` chạy trong DuckDB | Như cột bên trái, cùng SQL của `rules.py`, chạy bằng `spark.sql` |
| **gold**: tổng hợp để nuôi mô hình | 8 bảng tổng hợp (`staging.agg_*`, `staging.application_calendar`), chạy `src/sql/transform/1*.sql` | `gold/<bảng>/`, cùng file `1*.sql` qua `aggregate_queries` | `gold/<bảng>/`, cùng file `1*.sql` qua `aggregate_queries` |
| **Phục vụ** (chung) | Hợp đồng staging → `clean` (`staging.application_clean`) → `dw.*` (star schema) → `mart.*` (gồm `mart.v_application_wide`), trong file kho DuckDB | Như cột bên trái: `load_contract` nạp silver, quarantine và gold vào `staging.*` của kho, rồi chạy cùng các bước | Như cột bên trái |

Với `storage: lake`, hai engine **chỉ khác nhau ở bộ máy thực thi**, vì lake chỉ dùng `rules: v2`. Chúng chạy cùng SQL quy tắc và cùng SQL tổng hợp, ghi cùng layout lake và dựng cùng kho. `compare_lakes` và `compare_warehouses` kiểm chứng điều này trên dữ liệu sạch và dữ liệu bẩn, ở cả backfill và incremental ([Đối chiếu](#đối-chiếu-hcdw-parity)). Với `storage: warehouse`, engine `duckdb` không ghi lake. Bronze là chính các file nguồn, silver và gold là các bảng `staging.*` trong file kho. Hai tầng này vẫn được ghi xuống đĩa, nhưng là bảng DuckDB trong file kho chứ không phải Parquet. Các tầng phục vụ `dw` và `mart` giống nhau ở mọi tổ hợp.

## Công tắc

| Công tắc | Giá trị | Mặc định (v1) | Preset `v2` | Biến môi trường, tham số |
|---|---|---|---|---|
| `pipeline.engine` | `duckdb`, `spark` | `duckdb` | `spark` | `HCDW_ENGINE`, `hcdw etl --engine`, `hcdw worker --engine` |
| `pipeline.rules` | `v1`, `v2` | `v1` | `v2` | `HCDW_RULES`. Engine `spark` luôn chạy `v2`, xem [Quy tắc dữ liệu](#quy-tắc-dữ-liệu-pipelinerules) |
| `pipeline.storage` | `warehouse`, `lake` | `warehouse` | `lake` | `HCDW_STORAGE`, `hcdw etl --storage`. Engine `spark` luôn dùng `lake`, xem [Nơi dựng hợp đồng](#nơi-dựng-hợp-đồng-pipelinestorage) |
| `pipeline.mode` | `backfill`, `incremental` | `backfill` | `incremental` | `HCDW_MODE`, `hcdw worker --mode`, xem [pipeline.md](pipeline.md#hai-chế-độ-backfill-và-incremental) |

Mặc định là v1: `duckdb`, `rules: v1`, `storage: warehouse`, `backfill`. Preset `v2` (`HCDW_PROFILE=v2`, `--profile v2`) chọn `spark`, `rules: v2`, `storage: lake`, `incremental`, và thêm `api.reload_on_publish: true`, `cleaning.income_cap_basis: train`. Biến môi trường được ưu tiên hơn preset. Ví dụ, `HCDW_PROFILE=v2 HCDW_ENGINE=duckdb` chạy engine `duckdb` trên cùng lake với cùng quy tắc. Khi đo hiệu năng, mỗi tổ hợp engine × rules × storage là một *biến thể*, viết là `<engine>-<rules>-<storage>` ([Benchmark](#benchmark-hcdw-bench)).

```mermaid
flowchart LR
  F["bronze: file nguồn CSV, JSON, Parquet"] --> D["duckdb, storage warehouse: silver + gold là staging.* trong file kho"]
  F --> B["duckdb hoặc spark, storage lake: bronze Parquet"]
  B --> S["silver + quarantine"]
  S --> G["gold: cùng SQL 1*.sql"]
  D --> C["Hợp đồng staging"]
  G --> C
  C --> K["clean, load dw + mart, quality"]
  K --> W["Kho hc.duckdb; mô hình đọc mart.v_application_wide"]
```

## Hợp đồng staging

Hợp đồng là các bảng mà các bước sau đọc (`src/hcdw/contract.py`):

- bảng thô: `staging.application`, `staging.application_dates`, `staging.bureau`;
- 8 bảng tổng hợp: `agg_bureau_balance`, `agg_bureau`, `agg_previous`, `agg_installments`, `agg_pos`, `agg_cc`, `agg_credit_profile`, `application_calendar`.

Kiểu cột của hợp đồng không khai báo lại ở đâu cả. Kiểu được đọc từ DDL `01_staging.sql` và từ việc chạy SQL tổng hợp trên bảng rỗng. Nhờ vậy hợp đồng luôn khớp với engine `duckdb`.

## Kho công bố giống nhau ở hai engine

Engine nào dựng thì kho công bố cũng có cùng schema và cùng nội dung:

- **Mọi bảng staging thô** (8 bảng, `SOURCE_TABLES` trong `contract.py`: `application`, `bureau`, `bureau_balance`, `previous_application`, `installments_payments`, `pos_cash_balance`, `credit_card_balance`, `application_dates`). Với `storage: lake`, `load_contract` (`src/hcdw/lake.py`) nạp cả 8 bảng từ `silver/` vào kho, kể cả các bảng con.
- **`staging.quarantine`**: engine `duckdb` với `storage: warehouse` và `rules: v2` ghi trực tiếp; với `storage: lake` (cả hai engine) nạp từ `quarantine/` của lake. Với `rules: v1` bảng rỗng.
- 8 bảng tổng hợp, `staging.application_clean`, toàn bộ `dw.*` và `mart.*`.
- **`meta.build_info`**: một dòng cho biết kho được dựng thế nào, xem [star_schema.md](star_schema.md#bảng-meta).

**Cột lineage.** Mỗi bảng staging thô kết thúc bằng hai cột `_batch_id` (lô landing mà dòng đến; file đọc từ thư mục nguồn mang giá trị `backfill`, giống quarantine và lake) và `_source` (tên nguồn trong danh mục `sources`). Cả hai engine và cả hai bộ quy tắc đều điền hai cột này; không bao giờ để NULL. `contract.columns()` bỏ qua chúng (`staging_columns()` trả cả hai), nên chúng không bao giờ được đọc từ file nguồn hay bị coi là dữ liệu: quy tắc trùng dòng, `_row` của quarantine, schema tải lên của API và `make-sources` chỉ thấy các cột dữ liệu.

## Một định nghĩa cho mỗi thứ

| Thứ | Định nghĩa duy nhất ở | Dùng bởi |
|---|---|---|
| Danh sách nguồn | `sources` trong `configs/settings.yaml` | cả hai engine, `make-sources`, `bench` |
| Tìm file nguồn | `src/hcdw/source_files.py` (`locate`, `find_in_dirs`, `file_format`) | cả hai engine, `make-sources`, `bench` |
| Phép tổng hợp | `src/sql/transform/1*.sql` | DuckDB chạy trực tiếp; Spark và chế độ incremental chạy cùng file qua `aggregate_queries` |
| Ép kiểu và quy tắc silver (`rules: v2`) | `src/hcdw/rules.py` (`cast_sql`, `silver_sql`), sinh SQL cho từng dialect | engine `spark`; engine `duckdb` khi `rules: v2` |
| Layout của lake, nạp hợp đồng từ lake, commit của lake | `src/hcdw/lake.py` (đường dẫn từng tầng, `read_partitioned`, `load_contract`, `committed` / `commit` / `rollback` / `recover`) | cả hai engine khi `storage: lake` |
| Nạp một file vào staging (`rules: v1`) | `load_file` trong `src/hcdw/etl/extract.py` | engine `duckdb`; `load_contract` khi nạp silver vào kho |
| Kiểu cột hợp đồng, cột lineage | `src/hcdw/contract.py` (`columns`, `staging_columns`, `LINEAGE_COLUMNS`) | cả hai engine, đối chiếu |
| Dấu hợp đồng (SQL, danh mục nguồn, quy tắc dữ liệu) | `contract_hash` trong `src/hcdw/ops.py` | `meta.build_info.contract_hash`; cùng phần đó nằm trong dấu cấu hình của chế độ incremental |

`aggregate_queries` (`src/hcdw/etl/aggregate.py`) là bộ dịch duy nhất của các file này thành truy vấn trên view `s_<bảng>` / `g_<bảng>`; gold của lake (cả hai engine) và chế độ incremental dùng nó. File `1*.sql` viết bằng phần SQL chung của DuckDB và Spark SQL (`CAST(x AS kiểu)`). Phép trừ ngày khác cú pháp giữa hai dialect, nên đi vào SQL qua placeholder `{{application_offset_sql}}` và `{{outcome_offset_sql}}` (`days_since_anchor_sql` trong `src/hcdw/config.py`). Quy tắc dữ liệu chung đi theo cùng cách: `src/hcdw/rules.py` sinh SQL một lần cho cả hai dialect, mỗi engine chỉ đọc file và chạy SQL đó.

## Danh mục nguồn và nguồn nhiều định dạng

Mỗi nguồn trong `sources` khai báo: bảng staging nó đổ vào (`table`), file Kaggle nó được mô phỏng từ (`from`), định dạng hệ thống đó gửi (`format`), các cột bắt buộc (`keys`) và với hồ sơ vay thì `is_train`.

| Nguồn | Hệ thống giả định | Định dạng |
|---|---|---|
| `application` | App/web: hồ sơ mới, không có `TARGET` | JSON Lines |
| `application_history` | Hệ thống lõi: khoản vay lịch sử, có `TARGET` | Parquet |
| `application_dates` | Hệ thống ghi ngày (mô phỏng) | CSV |
| `bureau`, `bureau_balance` | Credit Bureau | CSV |
| `previous_application`, `installments_payments`, `pos_cash_balance`, `credit_card_balance` | Hệ thống lõi | Parquet |

`hcdw make-sources` ghi bộ nguồn này vào `data/sources/` từ các file Kaggle. **Đây là dữ liệu mô phỏng**: cùng các dòng của Kaggle, chỉ khác định dạng. Cột nào kho biết kiểu thì được ép theo kiểu staging; cột khác giữ dạng chữ. Parquet được ghi bằng pyarrow, vì Spark 3.5 không đọc được một số trang Parquet do DuckDB 2.0 ghi.

Cả hai engine tìm một nguồn theo tên nguồn trước, rồi theo tên Kaggle, và đọc theo đuôi file (`.csv`, `.csv.gz`, `.jsonl`, `.ndjson`, `.json`, `.parquet`). Vì vậy `hcdw etl --source sources` và `hcdw etl --source raw` đều chạy được với cả hai engine.

## Nơi dựng hợp đồng: `pipeline.storage`

| `pipeline.storage` | Hợp đồng staging được dựng ở | Áp dụng cho |
|---|---|---|
| `warehouse` (mặc định) | Ngay trong file kho đang dựng (`staging.*`) | engine `duckdb` |
| `lake` | [Data lake](#data-lake) Parquet ở `paths.lake_dir`, rồi `load_contract` nạp vào kho | engine `spark` (luôn luôn); engine `duckdb` khi chọn |

Chọn bằng `pipeline.storage`, biến `HCDW_STORAGE`, preset `v2` hoặc `hcdw etl --storage lake` cho một lần chạy. Hai tổ hợp bị từ chối ngay, trước khi đụng tới file nào:

- engine `spark` với `storage: warehouse` được yêu cầu rõ (`hcdw etl --engine spark --storage warehouse`): Spark không có kho riêng để dựng trong đó. Giá trị `pipeline.storage` / `HCDW_STORAGE` là lựa chọn của engine `duckdb`, như `pipeline.rules`; engine `spark` bỏ qua nó và dựng trong lake;
- engine `duckdb` với `storage: lake` và `rules: v1`: lake giữ silver và quarantine của bộ quy tắc chung, thứ `rules: v1` không tạo ra. Chọn thêm `HCDW_RULES=v2`.

`storage` hiệu lực ghi trong `meta.build_info`, báo cáo dựng kho, nhật ký chạy của worker và `data/ops/state.json`. Nó không đổi nội dung kho (engine `duckdb` với `rules: v2` cho cùng kho ở cả hai nơi), nên không nằm trong contract hash; nhưng đổi `storage` thì lần incremental sau chạy thành backfill, vì trạng thái để dựng tiếp nằm ở chỗ khác ([pipeline.md](pipeline.md#hai-chế-độ-backfill-và-incremental)).

## Data lake

Nằm ở `paths.lake_dir` (mặc định `data/lake/`), layout định nghĩa một lần trong `src/hcdw/lake.py`. Engine nào ghi thì lake cũng giống nhau từng tầng: engine `spark` ghi bằng `src/hcdw/spark/engine.py`, engine `duckdb` bằng `src/hcdw/etl/duckdb_lake.py`, cùng SQL của `rules.py` và cùng `aggregate_queries`. Vì vậy hai engine thêm lô vào cùng một lake được: lô 1 do `spark` ghi, lô 2 do `duckdb` ghi, lô 3 lại do `spark`. Mỗi lần backfill xoá rồi viết lại cả bốn tầng; lần chạy incremental chỉ thêm vào ([pipeline.md](pipeline.md#hai-chế-độ-backfill-và-incremental)). Khi dựng từ landing ([pipeline.md](pipeline.md)), mỗi lô là một partition `_batch_id=<lô>` riêng ở bronze, silver và quarantine; dòng trùng được giữ ở lô đến trước. Dựng từ thư mục nguồn thì mọi file là một lô, `backfill`.

| Đường dẫn | Nội dung |
|---|---|
| `bronze/<nguồn>/_batch_id=<lô>/` | Dòng đúng như lúc nhận, tên cột viết thường, giữ kiểu của file (CSV là chữ; JSON theo kiểu Spark đọc ra: số nguyên `BIGINT`, số khác `DOUBLE`, `true`/`false` `BOOLEAN`, còn lại là chữ), thêm `_source`, `_source_file`, `_format`, `_ingested_at` |
| `silver/<bảng>/_batch_id=<lô>/` | Dòng được nhận theo [quy tắc chung](#quy-tắc-dữ-liệu-pipelinerules), kiểu cột theo `01_staging.sql`, kèm cột lineage `_source`; mỗi lô được đọc với kiểu cột của chính nó |
| `quarantine/<bảng>/_batch_id=<lô>/` | Dòng bị silver từ chối, theo schema quarantine chung (`_table`, `_reason`, `_source`, `_source_file`, `_row`; `_batch_id` lấy từ tên thư mục) |
| `gold/<bảng>/` | 8 bảng tổng hợp của hợp đồng |
| `gold_next/`, `gold_prev/` | Chỉ có trong lúc chạy incremental: gold mới đang ghi, và gold đã commit được giữ lại cho tới khi lô được commit hoặc rollback |
| `_commits.json` | Các lô đã commit, theo thứ tự commit (`{"batches": [...], "updated_at": ...}`) |

Mỗi thư mục là các file Parquet của nó (`*.parquet`). Ở ba tầng có partition, mã lô là tên thư mục, không phải cột trong file (layout `partitionBy` của Spark); người đọc lấy `_batch_id` từ tên thư mục, dạng chữ, thành cột cuối (`lake.read_partitioned` với DuckDB; Spark đọc partition dạng chữ nhờ `spark.sql.sources.partitionColumnTypeInference.enabled=false`). Bảng không có dòng nào ở một tầng thì không có partition ở tầng đó.

**Commit.** Partition của một lô chỉ thuộc về lake khi lô đã được commit vào `_commits.json`: worker commit sau khi công bố kho, rollback lô bị từ chối hoặc lỗi (xoá đúng partition của lô đó, đưa gold về bản đã commit), và trước mỗi lần chạy incremental gỡ những gì một lần chạy chết giữa chừng để lại. Chi tiết và trường hợp worker chết giữa các bước: [pipeline.md](pipeline.md#hai-chế-độ-backfill-và-incremental). Trạng thái incremental vì vậy nằm trong lake, không phụ thuộc engine đã ghi nó.

**File Parquet của engine `duckdb`.** Mỗi tầng là một truy vấn DuckDB, đẩy ra dạng Arrow record batch và ghi thành file Parquet bằng `pyarrow`: mỗi batch (1 triệu dòng) là một file một row group, tám file được mã hoá cùng lúc, tên file xếp theo thứ tự của truy vấn. Không dùng `COPY` của DuckDB: trình đọc Parquet vectorized của Spark 3.5 từ chối các đoạn bit-packed có đệm mà DuckDB 2.0 ghi cho definition level và dictionary id, trong khi Spark phải đọc được silver và gold do DuckDB ghi. Silver chạy SQL của `src/hcdw/rules.py` trên một view bronze cho mỗi lô của mỗi nguồn: `spark.sql` trên temp view ở engine `spark`, `read_parquet` ở engine `duckdb`. Gold của engine `duckdb` được ghi theo đúng kiểu cột của hợp đồng; `load_contract` ép gold về kiểu đó với cả hai engine.

## Quy tắc dữ liệu: `pipeline.rules`

| `pipeline.rules` | Ép kiểu | Dòng lỗi | Áp dụng cho |
|---|---|---|---|
| `v1` (mặc định) | `TRY_CAST` của DuckDB | Không có quarantine: giá trị sai kiểu thành NULL; hồ sơ trùng mã bị khoá chính chặn ở bước load và cả lần chạy bị từ chối (trừ dòng của các lô đã công bố, xem [pipeline.md](pipeline.md#worker)) | engine `duckdb` |
| `v2` | Quy tắc chung (bảng dưới) | Từng dòng vào quarantine kèm lý do, phần còn lại của lô đi tiếp | engine `spark` (luôn luôn); engine `duckdb` khi chọn |

Chọn bằng `pipeline.rules`, biến `HCDW_RULES` hoặc preset `v2`. Với engine `spark`, giá trị `v1` không có tác dụng. `rules` hiệu lực ghi trong báo cáo dựng kho, nhật ký chạy của worker và dấu cấu hình của chế độ incremental (đổi `rules` thì lần incremental sau chạy thành backfill).

Hai engine cùng `rules: v2` chạy đúng cùng SQL, nên phải cho cùng kho và cùng quarantine cả trên dữ liệu bẩn (`tests/test_parity_matrix.py`). Engine `duckdb` với `rules: v1` chỉ được đòi cho cùng kết quả trên dữ liệu sạch: `TRY_CAST` nhận `'0x1F'` (31), `'1_000'` (1000) và ngày dạng `2017/06/25`, còn quy tắc chung trả NULL.

**Ép kiểu** (`cast_sql`), từ chữ, giống hệt nhau ở hai dialect:

| Kiểu staging | Nhận | Ví dụ |
|---|---|---|
| `BIGINT`, `INTEGER` | Bỏ khoảng trắng hai đầu, rồi chỉ nhận `^[+-]?[0-9]+([.][0-9]+)?$`; phần lẻ làm tròn ra xa số 0; ngoài miền của kiểu thành NULL | `' 7 '` → 7, `'2.5'` → 3, `'-2.5'` → -3, `'3000000000'` → NULL với `INTEGER`; `'0x1F'`, `'1_000'`, `'1e3'`, `'NaN'` → NULL |
| `DOUBLE` | Số thập phân hoặc dạng khoa học; NaN, vô cực và tràn số thành NULL | `'1e3'` → 1000, `'inf'` → NULL |
| `DATE` | Chỉ ISO `YYYY-MM-DD` và là ngày có thật (năm 0001–9999) | `'2017/06/25'`, `'2017'`, `'2017-02-30'` → NULL |
| `VARCHAR` | Bỏ khoảng trắng hai đầu | `' Cash loans '` → `'Cash loans'` |

Chữ rỗng hoặc chỉ có khoảng trắng là NULL với mọi kiểu. Ngày của `application_dates` vẫn lưu dạng chữ trong staging: được ép như `DATE` rồi ghi lại thành `YYYY-MM-DD`. Một dòng ngày có ngày không phải ISO vì thế mang ngày trống, và kiểm tra chất lượng `source:application_dates_parse` từ chối cả lô.

File không phải chữ (số trong JSON, Parquet) trước hết được đổi thành cùng một dạng chữ ở hai dialect (`text_sql`): số đi vào cột số nguyên được làm tròn trước (cùng quy tắc), số nguyên được viết không có phần lẻ hay số mũ. Số lẻ đi vào cột `VARCHAR` là trường hợp duy nhất mỗi dialect viết khác nhau (`'12345678.5'` / `'1.23456785E7'`).

**Silver** (`silver_sql`) từ chối mỗi dòng với một lý do, xét theo thứ tự:

| `_reason` | Khi nào |
|---|---|
| `missing_key` | Một cột trong `keys` của nguồn là NULL sau khi ép kiểu (trống, `'NaN'`, không phải số) |
| `target_not_allowed` | Hồ sơ mới (nguồn `is_train: false`) lại có `TARGET` |
| `target_required` | Khoản vay lịch sử (nguồn `is_train: true`) thiếu `TARGET` |
| `duplicate_application_id` | `application`, `application_dates`: `SK_ID_CURR` đã được nhận |
| `duplicate_row` | Bảng khác: một dòng giống hệt (mọi cột) đã được nhận (gửi lặp) |
| `duplicate_bureau_id` | `bureau`: `SK_ID_BUREAU` đã được nhận với nội dung khác. Bản giao đầu tiên được giữ, như hồ sơ |

"Đã được nhận" là: ở một lô trước, hoặc trước đó trong cùng lần nạp. Chỉ dòng đã qua các kiểm tra trước mới được xếp hạng, nên một bản giao bị từ chối không chặn bản giao đúng gửi sau. Thứ tự xếp hạng: dòng đã nhận ở các lô trước (chế độ incremental), rồi `_batch_id` (mã lô sắp theo lúc đến), rồi `_source_file`, rồi chính giá trị của dòng. Hai dòng trong cùng một file được xếp theo giá trị của chúng chứ không theo số dòng, vì không phải định dạng nào cũng cho hai engine biết số dòng.

**Cách hai engine chạy silver.** Hai engine chạy cùng một quy trình hai lượt (`rules.silver_relation`), cho đúng các dòng mà SQL một lượt (`silver_sql`) cho:
- Lượt một xét mọi dòng nhưng không dựng `_row` (JSON giá trị lúc nhận). Hai dòng giống nhau ở mọi thứ trừ chữ lúc nhận thì xếp tuỳ ý, và được đánh dấu. Dòng bị từ chối cũng được đánh dấu.
- Quyết định về một dòng chỉ phụ thuộc các dòng cùng giá trị khoá của bảng (`prior_key`): kiểm tra khoá và `TARGET` chỉ nhìn chính dòng đó, và mọi bước kiểm tra trùng đều chia nhóm theo một tập cột có chứa khoá đó. Vì vậy lượt hai chạy quy tắc đầy đủ, có `_row`, trên đúng các nhóm khoá có dòng được đánh dấu, rồi thay kết quả lượt một của các nhóm đó.
- Lô sạch (thường gặp) không cần lượt hai, nên `_row` chỉ được dựng cho dòng bị từ chối.

Mỗi lượt được lưu một lần: bảng tạm với DuckDB, file Parquet tạm trong `spark.local.dir` với Spark. Silver và quarantine cùng đọc từ đó, và kết quả đã cố định trước khi lần chạy incremental ghi thêm vào thư mục silver mà nó đọc các dòng cũ. Spark chạy silver của ba bảng cùng lúc. JVM của Spark chạy với `-XX:-DontCompileHugeMethods`: mã sinh cho phép ép kiểu của các bảng rộng vượt giới hạn 8000 byte mà HotSpot chịu biên dịch, và nếu không có cờ này thì mã đó chỉ được thông dịch.

**Quarantine** có một schema cho mọi bảng: `_table`, `_reason`, `_batch_id`, `_source`, `_source_file`, `_row` (giá trị như lúc nhận của các cột staging, dạng JSON text). Với `storage: warehouse`, engine `duckdb` ghi vào bảng `staging.quarantine` của kho; với `storage: lake`, engine ghi vào `quarantine/<bảng>/` của lake rồi nạp vào `staging.quarantine` của kho, nên kho nào cũng giữ cùng các dòng bị từ chối.

Spark chạy ở chế độ `local[*]`. Cấu hình nằm ở mục `spark` của `settings.yaml` (bộ nhớ driver, số partition khi shuffle). Spark 3.5 cần Java 17: `JAVA_HOME`, nếu không có thì dùng thư mục đầu tiên tồn tại trong `spark.java_home_candidates`. Thư mục tạm của Spark và của JVM theo biến `TMPDIR`.

## Đối chiếu: `hcdw parity`

`hcdw parity --source <nguồn>` dựng kho bằng cả hai engine từ cùng dữ liệu vào `data/bench/parity/`, rồi so (`compare_warehouses` trong `src/hcdw/parity.py`):

- **mọi bảng `staging`**: 8 bảng thô, 8 bảng tổng hợp, `application_clean`; thêm `staging.quarantine` khi cả hai kho cùng `rules: v2` (đọc từ `meta.build_info`), vì `v1` không có quarantine;
- **mọi bảng `dw`**: chiều, fact, và `dw.fact_risk_assessment` / `dw.fact_rule_hit` (có dòng khi chạy thêm `--score`, chấm cả hai kho bằng mô hình có sẵn).

Cách ghép dòng:

| Bảng | Ghép theo |
|---|---|
| `application`, `application_dates`, `application_clean`, bảng tổng hợp | `sk_id_curr` (`agg_bureau_balance`: `sk_id_bureau`) |
| `bureau` | `sk_id_bureau` |
| `previous_application` | `sk_id_prev` |
| `bureau_balance`, `installments_payments`, `pos_cash_balance`, `credit_card_balance`, `quarantine` | Không có khoá: so cả dòng, như một tập có lặp (mỗi dòng phải xuất hiện cùng số lần) |
| `dw.*` | Khoá chính; chiều có khoá thay thế thì theo khoá nghiệp vụ (ràng buộc `UNIQUE`) |

Nếu khoá bị lặp ở một trong hai kho, bảng đó được so cả dòng thay vì ghép theo khoá, để hai dòng cùng khoá không bị ghép chéo thành khác biệt giả.

Những gì không so theo giá trị:

- **Khoá thay thế** của `dim_customer`, `dim_credit_history`, `dim_contract`, `dim_region`, `dim_bureau_category` là số do bước load đánh: bị bỏ qua. Khoá ngoại trỏ tới chúng được thay bằng khoá nghiệp vụ của dòng được trỏ (cột `<khoá ngoại>__<cột nghiệp vụ>`), nên fact vẫn được so đúng nội dung.
- **`_batch_id`** được so theo thứ hạng của lô trong bảng, không theo mã lô: mỗi vùng landing tự đặt mã lô riêng. Một dòng nằm ở lô khác vẫn bị phát hiện.
- `scored_at` và `built_at` (thời điểm, không phải nội dung).

`compare_lakes` (cùng file) so hai lake theo cùng cách, từng tầng: mọi thư mục có file Parquet của bronze, silver, quarantine và gold (mọi partition đang có, đã commit hay chưa; `_commits.json` không được so); cột ghép theo tên (kiểu cột phải giống nhau), `_batch_id` theo thứ hạng lô (lấy từ thư mục partition), bỏ qua `_ingested_at` (thời điểm nhận), gold so theo kiểu của hợp đồng. `tests/test_parity_matrix.py` dùng nó để chứng minh lake do engine `duckdb` ghi và lake do engine `spark` ghi từ cùng các lô là một, trên dữ liệu sạch và lô bẩn, backfill và incremental. `tests/test_incremental.py` dùng nó cho lake mà hai engine luân phiên thêm lô vào (bằng lake backfill của mọi lô), cho lake sau khi một lô bị rollback (bằng lake trước lô đó) và sau khi worker chết giữa chừng.

`hcdw parity --incremental --engine <engine>` so backfill với incremental của một engine thay vì so hai engine ([pipeline.md](pipeline.md#hai-chế-độ-backfill-và-incremental)); kết quả ở `data/bench/parity/parity_incremental_<engine>.json`.

Mọi cột phải bằng nhau. Riêng cột số thực của dòng ghép theo khoá được lệch tương đối 1e-9, vì hai engine cộng số thực theo thứ tự khác nhau nên các bit cuối có thể khác; bảng so cả dòng (bảng thô không khoá, quarantine) phải bằng nhau tuyệt đối, vì giá trị chỉ được ép kiểu từ cùng dữ liệu, không qua phép cộng. Kết quả ghi vào `data/bench/parity/parity_report.json`; lệnh trả mã lỗi 1 nếu hai engine không khớp.

## Benchmark: `hcdw bench`

Đơn vị được đo là một **biến thể** `<engine>-<rules>-<storage>`:

| Biến thể | Ý nghĩa |
|---|---|
| `duckdb-v1-warehouse` | Mặc định v1: DuckDB, `TRY_CAST`, silver và gold là bảng trong file kho |
| `duckdb-v2-warehouse` | DuckDB, quy tắc chung, vẫn dựng trong file kho |
| `duckdb-v2-lake` | DuckDB ghi lake bronze / silver / quarantine / gold |
| `spark-v2-lake` | Spark ghi cùng lake đó (engine `spark` chỉ có biến thể này) |

`duckdb-v2-lake` và `spark-v2-lake` làm cùng một khối việc: cùng quy tắc, cùng các tầng ghi ra đĩa, cùng SQL. Đây là phép so sánh ngang nhau giữa hai engine. `duckdb-v1-warehouse` cho biết kho mặc định tốn bao nhiêu. Một tổ hợp mà pipeline từ chối (`spark-v2-warehouse`, `spark-v1-lake`, `duckdb-v1-lake`) bị báo lỗi trước khi đo.

| Phần | Đo gì |
|---|---|
| B1 | Thời gian và bộ nhớ đỉnh khi dựng kho (backfill) bằng mỗi biến thể, ở các mức dữ liệu `--scales` (mặc định 25%, 50%, 100%, 2×, 4×) |
| B2 | Dung lượng và thời gian đọc toàn bộ của mỗi nguồn ở dạng CSV và Parquet |
| B3 (`--latency`) | Độ trễ từ lúc nộp một lô hồ sơ mới đến lúc công bố, theo biến thể × chế độ × cỡ lô (`--sizes`, mặc định 1, 100, 10.000), qua cửa nạp và worker thật |

- **Chọn biến thể:** `--variants duckdb-v2-lake,spark-v2-lake` (phép so trong [benchmark.md](benchmark.md)); thêm `duckdb-v1-warehouse` nếu muốn đo cả kho mặc định. Cũng có thể dùng `--engines duckdb,spark` (mặc định): mỗi tên engine là engine đó với `pipeline.rules` / `pipeline.storage` đang cấu hình. Với cấu hình mặc định, hai tên này là `duckdb-v1-warehouse` và `spark-v2-lake`. Không dùng cả hai tham số cùng lúc.
- **Mức dữ liệu dưới 100%:** lấy mẫu khách theo hash của `SK_ID_CURR`, kèm toàn bộ lịch sử của các khách đó.
- **Mức nhân bản:** chép dữ liệu nhiều lần, mỗi bản dời mọi khoá (`SK_ID_CURR`, `SK_ID_BUREAU`, `SK_ID_PREV`) sang một dải mới, nên không có mã trùng.
- **Đầu vào:** mọi mức đều là CSV, nên mọi biến thể đọc đúng cùng một bộ file. Đầu vào sinh ra được giữ lại trong `paths.bench_dir` (`input_<mức>/`, biến `BENCH_DIR` thay được thư mục này) và dùng lại ở lần đo sau.
- **Cách chạy:** mỗi lần đo B1 là một tiến trình riêng (Spark khởi động JVM mới), có timeout (`--timeout`, mặc định 1800 giây), chạy `pipeline.run` với đúng engine, rules và storage của biến thể. Bộ nhớ đỉnh là tổng RSS lớn nhất của cây tiến trình, lấy mẫu mỗi 0,5 giây.
- **Kết quả:** ghi vào `data/bench/results/`, hoặc vào thư mục `--out`. Mỗi dòng có các cột `variant`, `engine`, `rules`, `storage`:
  - `bench_raw.csv`: từng lần chạy;
  - `bench.csv`: trung vị theo mức và biến thể;
  - `storage.csv`: kết quả B2 (`--no-storage` để bỏ qua);
  - `bench_env.json`: CPU, RAM, hệ điều hành, phiên bản phần mềm và cấu hình Spark;
  - `latency.csv`: kết quả B3, mỗi lần chạy một dòng kèm thời gian từng chặng.

B3 chạy trong một khu riêng `<bench_dir>/b3/<biến thể>/` (landing, kho, lake riêng): lô đầu là dữ liệu đã cho (`--source`), các lô sau là hồ sơ mới **tổng hợp** từ bộ sinh fixture. Worker chạy ngay trong tiến trình đo, như một `hcdw worker` đang chạy, nên JVM chỉ khởi động một lần. Worker đọc rules và storage của biến thể qua `HCDW_RULES` / `HCDW_STORAGE`; hai biến này được trả lại như cũ sau phép đo. Các lần chạy incremental được đo với cả hai giá trị `cleaning.income_cap_basis`. B3 cần một mô hình đã train trên cùng dữ liệu với `--source`; nếu không, mọi lô bị từ chối.

Bộ nhớ đỉnh được lấy bằng lệnh `ps`. Nơi không chạy được `ps` (ví dụ trong sandbox), cột `peak_rss_mb` để trống và lệnh in cảnh báo.

Kết quả đo trên máy của nhóm: [benchmark.md](benchmark.md).
