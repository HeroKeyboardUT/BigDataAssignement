# Kết quả benchmark: DuckDB và Spark

Trang này so hai engine trên **cùng một khối việc**. Đơn vị được đo là một **biến thể** `<engine>-<rules>-<storage>` ([engines.md](engines.md#benchmark-hcdw-bench)), và hai biến thể được so là:

| Biến thể | Làm gì |
|---|---|
| `duckdb-v2-lake` | DuckDB ghi lake bronze → silver + quarantine → gold (Parquet) theo quy tắc chung `src/hcdw/rules.py`, rồi nạp hợp đồng vào kho |
| `spark-v2-lake` | Spark làm đúng các việc đó: cùng SQL quy tắc, cùng SQL tổng hợp, cùng layout lake |

Hai biến thể cho ra cùng một lake và cùng một kho (`hcdw parity`, [engines.md](engines.md#đối-chiếu-hcdw-parity)), nên khoảng cách thời gian giữa chúng là khoảng cách của engine. Biến thể mặc định `duckdb-v1-warehouse` làm một khối việc khác (không ghi lake, không cách ly dòng lỗi) nên không nằm trong phép so này.

| Phần | Lệnh | File gốc |
|---|---|---|
| B1 | `hcdw bench --source raw --scales 0.25,0.5,1,2,4 --repeats 3 --timeout 1800 --variants duckdb-v2-lake,spark-v2-lake --no-storage --out data/bench/results/variants` | `data/bench/results/variants/bench.csv`, `bench_raw.csv` |
| B2 | `hcdw bench --source raw` (phần CSV / Parquet) | `data/bench/results/storage.csv` |
| B3 | `hcdw bench --latency --source raw --variants duckdb-v2-lake,spark-v2-lake --out data/bench/results/variants` | `data/bench/results/variants/latency.csv` |
| Đối chiếu incremental | `hcdw parity --incremental --engine <engine> --source raw` | `data/bench/parity/parity_incremental_<engine>.json` |

## Môi trường

| Mục | Giá trị |
|---|---|
| Máy | Mac Apple Silicon (arm64), 8 CPU, 32 GB RAM, macOS |
| Phần mềm | Python 3.11, DuckDB 2.0.0, PySpark 3.5.10, OpenJDK 17 |
| Spark | `local[*]`, `driver_memory: 8g`, `shuffle_partitions: 32` |
| DuckDB | Cấu hình mặc định (giới hạn bộ nhớ của DuckDB là 80% RAM) |
| Dữ liệu | Kaggle Home Credit, đầu vào CSV; mức 2× và 4× là bản sao dời khoá |

## B1. Thời gian và bộ nhớ khi dựng kho (backfill)

Mỗi ô là trung vị của 3 lần chạy. Cả 30 lần chạy đều thành công và đều qua cổng chất lượng.

| Mức dữ liệu | Hồ sơ | `duckdb-v2-lake` (giây) | `spark-v2-lake` (giây) | Spark / DuckDB | Bộ nhớ đỉnh DuckDB | Bộ nhớ đỉnh Spark |
|---|---:|---:|---:|---:|---:|---:|
| 25% | 88 977 | 12,2 | 70,1 | 5,7× | 2,3 GB | 5,0 GB |
| 50% | 178 166 | 20,2 | 97,1 | 4,8× | 3,9 GB | 6,1 GB |
| 100% | 356 255 | 36,0 | 157,2 | 4,4× | 6,9 GB | 9,0 GB |
| 2× | 712 510 | 69,6 | 287,8 | 4,1× | 10,8 GB | 9,2 GB |
| 4× | 1 425 020 | 142,1 | 506,5 | 3,6× | 13,8 GB | 9,3 GB |

Bộ nhớ đỉnh là tổng RSS lớn nhất của tiến trình dựng kho và các tiến trình con của nó (với Spark là cả JVM).

```mermaid
xychart-beta
  title "Thời gian dựng kho (giây)"
  x-axis ["25%", "50%", "100%", "2×", "4×"]
  y-axis "giây" 0 --> 550
  line [12.2, 20.2, 36.0, 69.6, 142.1]
  line [70.1, 97.1, 157.2, 287.8, 506.5]
```

```mermaid
xychart-beta
  title "Bộ nhớ đỉnh (GB)"
  x-axis ["25%", "50%", "100%", "2×", "4×"]
  y-axis "GB" 0 --> 15
  line [2.3, 3.9, 6.9, 10.8, 13.8]
  line [5.0, 6.1, 9.0, 9.2, 9.3]
```

Ở biểu đồ thời gian, đường thấp hơn là `duckdb-v2-lake`. Ở biểu đồ bộ nhớ, đường bắt đầu thấp rồi vượt lên là `duckdb-v2-lake`; đường đi ngang quanh 9 GB là `spark-v2-lake`.

### Thời gian từng tầng (mức 100%)

| Bước | `duckdb-v2-lake` (giây) | Tỷ lệ | `spark-v2-lake` (giây) | Tỷ lệ | Spark / DuckDB |
|---|---:|---:|---:|---:|---:|
| Khởi động Spark (JVM) | – | – | 6,6 | 4% | – |
| bronze: đọc CSV, ghi Parquet theo lô | 8,1 | 23% | 38,7 | 25% | 4,8× |
| silver: ép kiểu, cách ly dòng lỗi, khử trùng lặp, ghi Parquet theo lô | 16,1 | 45% | 69,3 | 44% | 4,3× |
| gold: 8 bảng tổng hợp | 1,1 | 3% | 30,6 | 19% | 29× |
| Nạp hợp đồng vào DuckDB | 3,5 | 10% | 3,3 | 2% | 1× |
| clean, load, kiểm tra chất lượng | 6,4 | 18% | 7,0 | 4% | 1× |
| Còn lại (khởi động Python, mở kho) | 0,9 | 2% | 1,8 | 1% | – |
| **Tổng** | **36,0** | | **157,2** | | **4,4×** |

Từ bước nạp hợp đồng trở đi, cả hai biến thể chạy cùng một mã trên DuckDB, nên thời gian bằng nhau. Toàn bộ khoảng cách nằm ở ba tầng của lake.

### Chi phí cố định và chi phí theo dữ liệu

Thời gian của cả hai biến thể gần như là một đường thẳng theo lượng dữ liệu. Tách nó thành phần cố định (trả một lần mỗi lượt dựng) và phần tăng theo dữ liệu, bằng cách khớp một đường thẳng qua cả năm mức:

| | Chi phí cố định | Chi phí cho mỗi 1× dữ liệu (356 nghìn hồ sơ, khoảng 2,6 GB CSV) |
|---|---:|---:|
| `duckdb-v2-lake` | ≈ 2–4 s | ≈ 32–35 s |
| `spark-v2-lake` | ≈ 41–42 s | ≈ 116–117 s |
| Tỷ lệ | ≈ 10–20× | ≈ 3,4× |

Khoảng đầu là đường thẳng qua mức 25% và 100%, khoảng sau là đường khớp qua cả năm mức. Theo từng tầng (khớp qua năm mức), phần cố định của Spark là bronze ≈ 9 s, silver ≈ 17 s, gold ≈ 6 s; phần theo dữ liệu là bronze ≈ 30 s, silver ≈ 52 s, gold ≈ 26 s cho mỗi 1×. Với DuckDB, phần cố định của từng tầng gần bằng 0.

- **Phần cố định chiếm phần lớn khoảng cách ở dữ liệu nhỏ.** Ở mức 25%, khoảng 38 s trên 58 s chênh lệch là chênh lệch chi phí cố định; ở mức 4×, chỉ còn khoảng 10% của 364 s chênh lệch. Vì thế tỷ lệ Spark / DuckDB giảm dần từ 5,7× xuống 3,6× khi dữ liệu tăng, và tiến về tỷ lệ cận biên ≈ 3,4×.
- **Phần cố định của Spark** gồm: khởi động JVM và phiên Spark (6,6 s ở mỗi tiến trình mới); lập lịch hàng chục job nhỏ cho từng bảng ở từng tầng; mở, liệt kê và ghi các file Parquet, vốn không phụ thuộc số dòng. Phần cố định của DuckDB gần như chỉ là khởi động Python và mở file kho.

### Vì sao Spark tốn nhiều hơn cho mỗi dòng

- **Shuffle giữa các task trên một máy.** Phép window của silver (khử trùng lặp, "bản giao đầu tiên") và phép tổng hợp của gold buộc Spark chia lại dữ liệu theo khoá giữa các task (shuffle): serialize từng dòng, ghi qua đĩa cục bộ, rồi đọc lại. DuckDB làm cùng phép đó bằng hash table trong cùng một tiến trình, không serialize. Trên một máy không có cụm nào để chia tải, nên shuffle là chi phí thêm, không đổi lại được gì.
- **Gold là chỗ chênh nhiều nhất (≈ 29×).** Mỗi bảng tổng hợp là một job Spark riêng: đọc silver, shuffle theo khoá khách, ghi Parquet. DuckDB tổng hợp thẳng từ Parquet, song song trên mọi lõi, và dữ liệu sau tổng hợp nhỏ (một dòng mỗi khách).
- **Cả hai engine ghi cùng những tầng ấy.** Cả hai ghi bronze, silver, quarantine và gold xuống đĩa, cùng định dạng, cùng số dòng. Khoảng cách không đến từ việc một bên làm ít việc hơn.
- **Bộ nhớ đổi lấy thời gian.** Bộ nhớ của DuckDB tăng theo dữ liệu (2,3 GB → 13,8 GB). Bộ nhớ của Spark dừng quanh 9 GB từ mức 100% trở đi, vì heap của JVM bị giới hạn bởi `driver_memory: 8g`; phần vượt quá được Spark ghi tạm ra đĩa. Từ mức 2×, DuckDB dùng nhiều bộ nhớ hơn Spark.

## B2. CSV và Parquet

| Nguồn | CSV (MB) | Parquet (MB) | Nhỏ hơn | Đọc CSV (giây) | Đọc Parquet (giây) |
|---|---:|---:|---:|---:|---:|
| `application` | 25,3 | 3,7 | 6,8× | 0,19 | 0,03 |
| `application_history` | 158,4 | 20,7 | 7,7× | 0,34 | 0,10 |
| `application_dates` | 9,4 | 1,6 | 5,9× | 0,05 | 0,01 |
| `bureau` | 162,1 | 28,1 | 5,8× | 0,21 | 0,07 |
| `bureau_balance` | 358,2 | 11,4 | 31,4× | 0,48 | 0,15 |
| `previous_application` | 386,2 | 55,9 | 6,9× | 0,41 | 0,15 |
| `installments_payments` | 689,6 | 249,9 | 2,8× | 0,67 | 0,28 |
| `pos_cash_balance` | 374,5 | 89,1 | 4,2× | 0,48 | 0,23 |
| `credit_card_balance` | 404,9 | 97,8 | 4,1× | 0,56 | 0,27 |
| **Tổng** | **2 568,6** | **558,2** | **4,6×** | **3,39** | **1,29** |

Parquet ghi bằng nén ZSTD và đã ép kiểu như staging. Thời gian đọc là thời gian DuckDB đọc hết mọi cột. B2 đo định dạng file, không phụ thuộc engine hay biến thể.

## Nhận xét

- **`duckdb-v2-lake` nhanh hơn `spark-v2-lake` từ 3,6 đến 5,7 lần** trên cùng khối việc, và cho ra cùng lake, cùng kho. Khoảng cách hẹp dần khi dữ liệu tăng, vì phần cố định khoảng 41 s của Spark được chia cho nhiều dòng hơn. Phần còn lại (≈ 3,4× cho mỗi dòng) là chi phí shuffle của Spark trên một máy.
- **Thời gian của cả hai engine tăng gần tuyến tính.** Mỗi lần dữ liệu gấp đôi, thời gian tăng khoảng 1,4 đến 2 lần. Đến mức 4× (1,4 triệu hồ sơ, khoảng 10 GB CSV) vẫn chưa engine nào chạm giới hạn.
- **Bộ nhớ là chỗ Spark có lợi.** DuckDB dùng bộ nhớ tăng theo dữ liệu; Spark giữ một mức trần biết trước (≈ 9 GB) và đổi phần vượt thành thời gian ghi đĩa.
- **Parquet nhỏ hơn CSV khoảng 4,6 lần và đọc nhanh hơn khoảng 2,6 lần.** Bảng nhiều giá trị lặp như `bureau_balance` nén được hơn 30 lần.
- **Giới hạn của phép đo:** chỉ có một máy và Spark chạy `local[*]`, nên benchmark không cho thấy khả năng mở rộng ngang của Spark. Ưu thế đó chỉ xuất hiện khi dữ liệu vượt bộ nhớ hoặc ổ đĩa của một máy, hoặc khi có cụm nhiều máy để chia shuffle.

## B3. Độ trễ từ lúc nộp lô đến lúc công bố

Mỗi biến thể dùng một khu riêng dưới `data/bench/b3/<biến thể>/`: lô đầu tiên là toàn bộ dữ liệu thật, các lô sau là hồ sơ mới **tổng hợp** (bộ sinh fixture) kèm dòng ngày. Độ trễ tính từ lúc gửi lô vào cửa nạp đến lúc kho mới được công bố, gồm cả chấm điểm và kiểm tra chất lượng. Worker chạy trong cùng một tiến trình suốt phép đo, như một `hcdw worker` đang chạy, nên JVM của Spark chỉ khởi động một lần. Mỗi ô là một lần chạy; cả 18 lô đều được công bố.

| Biến thể | Chế độ | Lô 1 hồ sơ | Lô 100 hồ sơ | Lô 10.000 hồ sơ |
|---|---|---:|---:|---:|
| `duckdb-v2-lake` | backfill | 42,2 s | 41,5 s | 43,9 s |
| `duckdb-v2-lake` | incremental | 12,0 s | 12,1 s | 13,6 s |
| `spark-v2-lake` | backfill | 151,1 s | 149,5 s | 155,9 s |
| `spark-v2-lake` | incremental | 24,5 s | 24,0 s | 26,3 s |

Bảng dùng `cleaning.income_cap_basis: all`. Với `train`, các lần chạy incremental cho số gần như vậy (`duckdb-v2-lake` 11,4–13,9 s, `spark-v2-lake` 23,3–27,0 s).

### Thời gian từng chặng (lô 10.000 hồ sơ)

| Chặng | duckdb backfill | duckdb incremental | spark backfill | spark incremental |
|---|---:|---:|---:|---:|
| Nhận lô vào cửa nạp | 1,4 | 1,4 | 1,4 | 1,4 |
| Tìm khách bị ảnh hưởng | – | 0,2 | – | 0,2 |
| bronze | 8,4 | 0,2 | 39,5 | 0,7 |
| silver | 16,4 | 0,2 | 67,7 | 1,9 |
| gold | 1,1 | 0,4 | 30,1 | 10,4 |
| Nạp hợp đồng vào DuckDB | 3,5 | 3,6 | 3,4 | 3,4 |
| clean | 1,2 | 1,2 | 1,2 | 1,2 |
| load (dựng lại `dw`, `mart`) | 5,4 | 4,6 | 5,8 | 5,3 |
| Chấm điểm | 5,9 | 1,2 | 6,0 | 1,2 |
| Kiểm tra chất lượng | 0,2 | 0,2 | 0,2 | 0,2 |

### Nhận xét

- **Incremental nhanh hơn backfill khoảng 3,2–3,5 lần với DuckDB và khoảng 6 lần với Spark.** Backfill đọc lại toàn bộ khoảng 58 triệu dòng mỗi lần; incremental chỉ ghi lô mới vào bronze / silver và tính lại gold cho nhóm khách bị ảnh hưởng.
- **Độ trễ gần như không đổi theo cỡ lô** ở cả hai chế độ: lô 10.000 hồ sơ chỉ chậm hơn lô 1 hồ sơ khoảng 2 giây.
- **Phần còn lại của incremental là phần vẫn làm cho cả kho:** nạp hợp đồng từ lake vào DuckDB (khoảng 3,5 giây), `load` dựng lại `dw` và `mart` (khoảng 5 giây) và `clean` (khoảng 1 giây). Với Spark, gold chiếm thêm khoảng 10 giây vì mỗi bảng gold được viết lại khi ghép kết quả của nhóm khách vào.
- **Chấm điểm giảm từ 6 giây xuống 1,2 giây** vì chỉ hồ sơ bị ảnh hưởng được chấm lại; kết quả của mọi hồ sơ khác được chép từ kho đang công bố.
- **Trần thu nhập không dịch chuyển trong phép đo:** trên dữ liệu thật, phân vị 99,9% của thu nhập là một giá trị tròn mà rất nhiều hồ sơ cùng có, nên các lô hồ sơ mới không làm nó đổi, và cả hai cách tính trần đều chỉ chấm lại hồ sơ bị ảnh hưởng. Khi trần đổi, lần chạy incremental chấm lại mọi hồ sơ, thêm khoảng 5 giây.
- **Giới hạn của phép đo:** mỗi ô là một lần chạy; JVM đã khởi động sẵn (một tiến trình mới thêm khoảng 6–7 giây cho Spark).

## Đối chiếu incremental với backfill

`hcdw parity --incremental --engine <engine> --source raw` (mặc định `--share 0.1`): lô thứ nhất là toàn bộ dữ liệu trừ 4.895 hồ sơ mới (10% số hồ sơ mới, chọn theo hash), lô thứ hai là các hồ sơ đó kèm toàn bộ lịch sử của họ. Lô thứ hai được dựng hai lần, một lần backfill và một lần incremental, rồi hai kho được so với nhau. Engine `duckdb` chạy với `HCDW_RULES=v2 HCDW_STORAGE=lake` (biến thể `duckdb-v2-lake`).

| Biến thể | Lô thứ hai, backfill | Lô thứ hai, incremental | Hồ sơ được chấm lại | Kết quả |
|---|---:|---:|---|---|
| `duckdb-v2-lake` | 42,9 s | 15,1 s | 356.255 → 4.895 | 30/30 bảng giống hệt |
| `spark-v2-lake` | 157,6 s | 39,8 s | 356.255 → 4.895 | 30/30 bảng giống hệt |

30 bảng gồm mọi bảng staging (kể cả `staging.quarantine`) và mọi bảng `dw`, cả `dw.fact_risk_assessment` và `dw.fact_rule_hit`.
