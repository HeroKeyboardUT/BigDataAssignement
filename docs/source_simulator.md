# Source Simulator

Ứng dụng riêng ở `tools/source_simulator/`, viết bằng Streamlit, đóng vai một hệ thống nguồn: nhập một hồ sơ vay, sinh lịch sử tín dụng theo kiểu chọn, xem và sửa từng bảng, gửi vào cửa nạp, theo dõi lô qua worker, rồi so điều kho kết luận với điều lịch sử đó phải cho ra.

**Mọi giá trị đều là dữ liệu tổng hợp** (số ngẫu nhiên có seed), không phải khách hàng thật.

Ứng dụng chỉ dùng API công khai: `GET /api/ingest/sources`, `POST /api/ingest`, `GET /api/ingest/{batch_id}`, `GET /api/pipeline/runs/{run_id}`, `GET /api/assessment/{id}`, `GET /api/meta`. Hệ thống chính không import nó và không biết một lô đến từ đây.

```mermaid
flowchart LR
  A["Chọn kịch bản"] --> B["Hồ sơ + lịch sử tổng hợp (xem, sửa)"]
  B -->|"POST /api/ingest"| W["hcdw worker"]
  W --> R["Result: PASS / FAIL, assessment"]
  R --> G["Lưu ca test JSON"]
```

## Chạy

```bash
uv sync --all-extras            # hoặc pip install -e ".[simulator]"
hcdw serve --reload-on-publish  # API, tự mở lại kho khi worker công bố
hcdw worker                     # ở một cửa sổ khác
cd tools/source_simulator && streamlit run app.py
```

Chạy từ thư mục `tools/source_simulator` để Streamlit đọc `.streamlit/config.toml` (màu của web app). API ở địa chỉ khác `http://127.0.0.1:8000` thì đặt `HCDW_API_URL`, hoặc sửa ở thanh bên.

Kho phải có sẵn lịch sử (lô đầu tiên, xem [pipeline.md](pipeline.md)) và mô hình đã train (`models/`).

## Cách dùng

| Vùng | Nội dung |
|---|---|
| **Scenario** (trên cùng) | Một nút cho mỗi kiểu lịch sử, chọn được nhiều kiểu. Đổi kịch bản thì lịch sử được sinh lại |
| **Applicant** (trái) | Các trường chính của hồ sơ: thu nhập, khoản vay, tiền trả hằng kỳ, tuổi, số năm làm việc, loại thu nhập, ba điểm bên ngoài, ngày nộp. "New applicant" tạo hồ sơ mới với một `SK_ID_CURR` ngẫu nhiên 9 chữ số mà kho chưa có kết quả chấm (kiểm tra qua `GET /api/assessment/{id}`). Ô `SK_ID_CURR` sửa được: gõ một mã đã có để xem kho xử lý hồ sơ lặp lại thế nào (engine `duckdb` từ chối cả lô, engine `spark` cách ly dòng trùng); lịch sử được sinh lại theo mã mới. Mọi cột khác của hợp đồng nằm trong mục thu gọn |
| **Credit history** (thu gọn) | 6 bảng con dạng bảng tính, sửa hoặc thêm, xoá dòng được; được cố tình nhập sai |
| **Delivery formats** (thu gọn) | Định dạng của từng nguồn: CSV, JSON Lines, Parquet |
| **Send batch** | Gửi mỗi bảng không rỗng thành một file qua `POST /api/ingest` |
| **Result** (phải) | Trước khi gửi: mong đợi. Sau khi gửi: tự theo dõi lô cho tới khi worker công bố hoặc từ chối, rồi hiện PASS / FAIL, từng kiểm tra (mong đợi và thực tế), hạng, quyết định, PD, hạn mức, các yếu tố SHAP, liên kết tới Application details và nhật ký chạy, nút lưu ca test |
| **Thanh bên** | Địa chỉ API, trạng thái kết nối, các ca đã gửi trong phiên kèm kết quả, mở lại một ca đã lưu |

## Kiểu lịch sử và mong đợi

| Kiểu | Dữ liệu sinh ra | Luật nghiệp vụ phải vi phạm | Tình trạng tín dụng |
|---|---|---|---|
| `clean` | Trả đúng hạn, không quá hạn, mọi hồ sơ trước đều được duyệt | không | Clean history |
| `no_bureau` | Không có dòng bureau nào | không | No bureau |
| `many_refused` | Một hồ sơ trước được duyệt, ít nhất hai bị từ chối (tỷ lệ duyệt ≤ 1/3) | BR-RF-01 | Clean history |
| `often_late` | 30% kỳ trả góp trễ 5–25 ngày | BR-RF-02 | Clean history |
| `very_often_late` | 70% kỳ trả góp trễ 5–25 ngày | BR-RF-02, BR-RF-05 | Clean history |
| `severe_overdue` | Một tháng POS quá hạn 120 ngày | BR-RF-03 | Clean history |
| `bureau_overdue` | Khoản bureau đang mở quá hạn 40 ngày, còn nợ quá hạn | BR-RF-04 | Current overdue |

Chọn nhiều kiểu thì mong đợi là hợp các luật. `no_bureau` không đi cùng `bureau_overdue` được. Số ngày trễ luôn dưới 90, để chỉ `severe_overdue` chạm BR-RF-03.

Các kiểm tra trong ô Result (`sim_core.compare`):

- tập luật `BR-RF-*` bị vi phạm bằng đúng tập mong đợi (luật phân khúc BR-SEG-01 phụ thuộc tỷ lệ vỡ nợ của phân khúc, nên không nằm trong mong đợi);
- `credit_history_status` trong profile của assessment bằng mong đợi;
- không luật mong đợi nào nằm trong `rules_not_evaluated`.

## Ca test trong pytest

`tools/source_simulator/cases/` có một ca cho mỗi kiểu lịch sử. `tests/test_source_simulator.py` chạy từng ca từ đầu đến cuối: gửi qua `POST /api/ingest`, worker dựng kho (incremental) từ lịch sử fixture với mô hình train trên fixture, đọc `GET /api/assessment/{id}` rồi kiểm tra bằng `sim_core.compare`. Ca lưu từ ứng dụng chạy được ngay khi chép vào thư mục này. Một test khác chạy chính `app.py` ở chế độ headless (Streamlit `AppTest`): bấm Send, để worker chạy, rồi kiểm tra ô Result hiện PASS.

## Mã nguồn

| File | Nội dung |
|---|---|
| `tools/source_simulator/sim_core.py` | Bộ sinh hồ sơ và lịch sử, ghi file theo định dạng, so mong đợi với thực tế, ca test, client của API công khai |
| `tools/source_simulator/app.py` | Giao diện Streamlit |
| `tools/source_simulator/cases/*.json` | Ca test đã lưu |
| `tools/source_simulator/.streamlit/config.toml` | Màu của web app, tắt thanh công cụ Deploy |
