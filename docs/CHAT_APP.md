# Ứng dụng Chat trên TCP raw socket

Tài liệu này giải thích phần **chat** được thêm vào nhánh `feat/chat`: đã làm gì, chạy thế nào, liên quan tới kiến thức mạng máy tính nào, và hệ thống chạy ra sao trong từng tình huống.

---

## 1. Đã làm gì

Ứng dụng chat nhóm đơn giản. Nhiều người mở trang `/chat.html` trên trình duyệt, gõ tên và nhắn tin; ai cũng thấy tin của nhau sau khoảng 1–2 giây.

Mọi gói tin giữa trình duyệt và server đều đi qua **TCP tự viết bằng raw socket** của nhóm. Phần chat chỉ là "khách hàng" của tầng TCP đó.

| Phần | File | Nội dung |
|---|---|---|
| 1. Gọi route (hook) | `daemon/httpadapter.py` | Thêm hàm `run_hook(req)`: gọi hàm xử lý của route rồi bọc kết quả thành HTTP response (`200`/`500`, `Content-Type: application/json`, `Content-Length` đúng). Thay chỗ `TODO: handle for App hook here` ở cả `handle_client_raw` và `handle_client` |
| 2. API chat | `apps/chatapp.py` | Hai route: `POST /chat/send` (lưu tin) và `POST /chat/messages` (lấy tin mới). Tin lưu trong một list trong RAM, có khoá `threading.Lock` |
| | `start_chatapp.py` | Chương trình khởi động: chặn RST rồi chạy backend kèm các route chat |
| 3. Giao diện | `www/chat.html` | Trang chat. JavaScript viết thẳng trong file (framework chưa phục vụ được file `.js`) |
| | `static/css/chat.css` | Giao diện: bong bóng tin nhắn, tin của mình bên phải |
| Kiểm thử | `tests/chat_flow_sim.py` | Chạy toàn bộ luồng chat qua TCP raw socket bằng client giả lập, không cần root |

Trước khi sửa, mọi request trúng một route đều nhận về **response rỗng**, vì chỗ gọi hook vẫn đang để `TODO`. Vì vậy cả `/login`, `/echo` của `sampleapp.py` cũng chưa từng chạy được. Phần 1 sửa chuyện này cho mọi app, không riêng chat.

---

## 2. Cách chạy

### Trên Linux (raw socket, đúng như khi demo)

Server (cần `sudo` để tạo raw socket):
```bash
sudo python3 start_chatapp.py 192.168.1.15 9000 eth0
```
Thay `192.168.1.15` và `eth0` bằng IP và tên card mạng thật (`ip -br addr`). Không dùng `127.0.0.1`: backend từ chối localhost.

Client: mở trình duyệt **trên máy khác** cùng mạng, vào `http://192.168.1.15:9000/chat.html`. Mở thêm tab ẩn danh hoặc máy thứ ba để có người thứ hai.

### Kiểm thử không cần root (trên Mac/Linux)
```bash
python3 tests/chat_flow_sim.py
```
Kết quả mong đợi: tất cả dòng đều `HTTP/1.1 200 OK`, có tin của "An" và "Bình", và dòng cuối báo lỗi `user and text are required`.

---

## 3. Kiến trúc theo tầng

```
┌──────────────── Trình duyệt ────────────────┐        ┌──────────────── Server ───────────────────────┐
│ chat.html + JS                               │        │ apps/chatapp.py   send_message / get_messages  │  Tầng ứng dụng
│   fetch("/chat/send"), fetch("/chat/messages")│ HTTP  │ httpadapter.py    ghép request, run_hook()     │  (HTTP + JSON)
├──────────────────────────────────────────────┤ ◄────► ├────────────────────────────────────────────────┤
│ TCP của hệ điều hành                          │  TCP  │ streaprous_raw_connection.py                   │  Tầng giao vận
│                                              │ ◄────► │ accept / recv_worker / run_conn_send / FIN     │  (TCP tự viết)
├──────────────────────────────────────────────┤        ├────────────────────────────────────────────────┤
│ IP                                           │ ◄────► │ raw socket (IP_HDRINCL) – tự dựng IP header    │  Tầng mạng
└──────────────────────────────────────────────┘        └────────────────────────────────────────────────┘
```

Mỗi tầng chỉ "nói chuyện" với tầng ngay dưới nó. `chatapp.py` không hề biết có segment, ACK hay cwnd; nó chỉ nhận `body` (chuỗi JSON) và trả về một `dict`. Đây là **nguyên lý phân tầng**: thay TCP tự viết bằng TCP của hệ điều hành thì app chat không phải sửa dòng nào (bằng chứng: chạy được trên cả `handle_client` lẫn `handle_client_raw`).

---

## 4. Các khái niệm mạng máy tính liên quan

### 4.1 Mô hình client–server và HTTP
- **Client** (trình duyệt) luôn là bên **chủ động** gửi request; **server** chỉ trả lời.
- Một HTTP request gồm: dòng đầu (`POST /chat/send HTTP/1.1`), các **header**, một dòng trống `\r\n\r\n`, rồi **body**.
- Response gồm: dòng trạng thái (`HTTP/1.1 200 OK`), header, dòng trống, body.
- **Mã trạng thái** dùng trong bài: `200 OK`, `400 Bad Request` (request không đọc được), `404 Not Found`, `413 Payload Too Large`, `500 Internal Server Error` (hàm xử lý bị lỗi).

### 4.2 REST API và JSON
- Mỗi chức năng là một **đường dẫn + phương thức**: `POST /chat/send`, `POST /chat/messages`. Framework ánh xạ cặp `(method, path)` sang hàm Python qua `@app.route(...)`.
- Dữ liệu trao đổi dạng **JSON**, khai báo bằng header `Content-Type: application/json`.
- Lấy tin dùng `POST` có body `{"since": n}` thay vì `GET /chat/messages?since=n`, vì `Request` của framework chưa tách *query string* khỏi đường dẫn. Cách này đơn giản và vẫn đúng giao thức.

### 4.3 TCP là dòng byte, không phải dòng "tin nhắn"
- TCP chỉ đảm bảo **các byte tới đủ và đúng thứ tự**. Nó **không** đánh dấu đâu là đầu, đâu là cuối một request. Một request có thể bị chia thành nhiều segment (trình duyệt hay gửi header và body thành 2 gói).
- HTTP tự giải quyết bằng **đóng khung (framing)**: header kết thúc ở `\r\n\r\n`, body dài đúng `Content-Length` byte. Hàm `is_complete()` dựa vào đó để biết đã nhận đủ request chưa; test "split segments" kiểm tra đúng trường hợp này.
- `Content-Length` tính theo **byte**, không phải số ký tự. Chữ "à" trong UTF-8 chiếm 2 byte. `run_hook` luôn đo độ dài **sau khi** encode.

### 4.4 Mỗi request một kết nối TCP
- Server trả `Connection: close` và gửi **FIN** sau mỗi response. Vì vậy mỗi lần `fetch()` trình duyệt phải làm lại cả vòng: **bắt tay 3 bước → gửi request → nhận response → đóng kết nối**.
- Ưu điểm: đơn giản, mỗi request độc lập. Nhược điểm: tốn thêm khoảng 1 RTT cho handshake mỗi lần. HTTP/1.1 *keep-alive* giải quyết bằng cách dùng lại kết nối, nhưng phức tạp hơn nên chưa làm.
- Với phần communication, đây lại là điểm cộng: mở chat là tạo ra **rất nhiều kết nối ngắn** qua TCP tự viết, một bài test liên tục cho handshake, ACK, FIN.

### 4.5 Polling: vì sao trình duyệt phải hỏi liên tục
- Server đóng kết nối sau mỗi response nên **không thể chủ động đẩy** tin mới xuống trình duyệt.
- Giải pháp: trình duyệt hỏi định kỳ (mỗi `POLL_MS = 1500` ms): *"có tin nào mới hơn id X không?"* Đây gọi là **polling**.
- Đánh đổi: độ trễ tối đa khoảng 1.5 s; tốn request kể cả khi không có tin. Các cách tốt hơn (long polling, WebSocket, Server-Sent Events) đều cần giữ kết nối mở lâu, chưa phù hợp với server hiện tại.
- Tham số `since`: mỗi tin có `id` tăng dần. Trình duyệt nhớ `lastId` lớn nhất đã có, nên mỗi lần chỉ nhận **phần mới**, không tải lại toàn bộ lịch sử.

### 4.6 Đồng thời (concurrency)
- Backend tạo **một thread cho mỗi kết nối** (cộng thêm thread `recv_worker`). Hai người gửi tin cùng lúc thì hai thread cùng sửa list `messages`.
- `messages_lock` đảm bảo việc "gán id → tăng `next_id` → thêm vào list" diễn ra trọn vẹn, không bị xen giữa. Thiếu khoá có thể ra hai tin trùng id.

### 4.7 An toàn cơ bản
- **XSS**: tin nhắn được hiển thị bằng `textContent`, không dùng `innerHTML`. Ai gửi `<script>` hay `<b>` thì chỉ hiện ra chữ, không chạy được.
- **Giới hạn đầu vào**: tên ≤ 20 ký tự, tin ≤ 500 ký tự, chỉ giữ 200 tin gần nhất, request ≤ 1 MB (`413`). Tránh một client làm đầy bộ nhớ server.
- Chưa có đăng nhập: ai cũng có thể đặt tên bất kỳ. Phần xác thực (cookie, mục 2.2 của đề) là hướng phát triển.

---

## 5. Các luồng chạy của hệ thống

Quy ước: **C** = trình duyệt (client), **S** = server. Ở mọi case, khung "TCP" phía server là code raw socket của nhóm.

### Case 1 – Mở trang chat
```mermaid
sequenceDiagram
    participant C as Trình duyệt
    participant S as Server
    C->>S: SYN
    S->>C: SYN-ACK
    C->>S: ACK  (accept() trả conn_info, tạo recv_worker + handle_client_raw)
    C->>S: GET /chat.html
    Note over S: không có route → build_response đọc www/chat.html
    S->>C: 200 OK, ~4.5 KB kể cả header → 4 segment (slow start: 1 seg, rồi 2, rồi phần còn lại)
    C->>S: ACK (cộng dồn)
    S->>C: FIN
    Note over C,S: Lặp lại y hệt cho GET /css/chat.css (đọc từ static/css/)
```
Trang HTML (khoảng 4.3 KB) lớn hơn MSS (1460 byte) nên response được chia nhiều segment; `cwnd` giới hạn số segment gửi mỗi lượt.

### Case 2 – Gửi một tin nhắn
1. Người dùng bấm **Gửi** → JS gọi `fetch("/chat/send", {method: "POST", body: {"user","text"}})`.
2. TCP: bắt tay 3 bước, kết nối mới.
3. Request có thể tới thành **2 segment** (header trước, body sau). `recv_worker` đưa từng phần vào `ready_buffer`; `handle_client_raw` gọi `run_conn_recv` lặp lại cho tới khi `is_complete()` thấy đủ `Content-Length`.
4. `Request.prepare` tìm route `("POST", "/chat/send")` → `req.hook = send_message`.
5. `run_hook` gọi `send_message`: kiểm tra JSON, cắt độ dài, **khoá**, gán `id`, thêm vào list → trả `{"ok": true, "id": n}`.
6. `run_hook` bọc thành `HTTP/1.1 200 OK` + JSON; `run_conn_send` gửi và **chờ ACK hết**; `close_connection` gửi FIN.
7. Tin **không** được vẽ ngay; nó hiện ra ở lần polling kế tiếp, giống mọi người khác, nên thứ tự tin trên mọi máy luôn giống nhau.

### Case 3 – Polling lấy tin mới
```
C: POST /chat/messages {"since": 5}
S: lấy các tin có id > 5 (trong khoá) → {"messages": [ {id:6,...}, {id:7,...} ]}
C: vẽ tin 6, 7; lastId = 7; hẹn 1.5 s sau hỏi lại với since = 7
```
Không có tin mới thì server trả `{"messages": []}`; trình duyệt không vẽ gì.

### Case 4 – Hai người nói chuyện
```
t=0.0  An   POST /chat/send "Chào"        → server lưu id=1
t=0.4  Bình POST /chat/messages since=0   → nhận [id=1]     → thấy "Chào"
t=0.9  Bình POST /chat/send "Hi An"       → server lưu id=2
t=1.5  An   POST /chat/messages since=1   → nhận [id=2]     → thấy "Hi An"
```
Mỗi mũi tên là **một kết nối TCP riêng**. Server không cần biết ai đang online; trạng thái duy nhất là list `messages`.

### Case 5 – Dữ liệu không hợp lệ
- Tên hoặc nội dung rỗng → `{"ok": false, "error": "user and text are required"}`; JS hiện `alert`.
- Body không phải JSON → `{"ok": false, "error": "body must be a JSON object"}`.
- `since` không phải số → coi như `0`.
- Dòng đầu request sai (`garbage`) → `400 Bad Request` (do `httpadapter`, trước khi tới app).

### Case 6 – Hàm xử lý bị lỗi
Nếu hàm route ném exception, `run_hook` bắt lại, in log và trả `500 Internal Server Error` kèm `{"ok": false, ...}`. Server **không chết**, kết nối vẫn được đóng bằng FIN (khối `finally`).

### Case 7 – Mất gói trên đường truyền
Ví dụ một segment của trang `chat.html` bị mất:
- Client gửi dup ACK; đủ 3 dup ACK thì server **fast retransmit**, hoặc hết hạn timer thì **timeout retransmit**.
- `run_conn_send` chỉ trả về khi **mọi byte đã được ACK**, sau đó mới gửi FIN.
- Tầng ứng dụng **không hề biết** đã có mất gói: trang hiện ra đầy đủ, chỉ chậm hơn. Đây là ý nghĩa của "TCP cung cấp dịch vụ truyền tin cậy" cho tầng trên.

### Case 8 – Server tắt hoặc mất mạng
- `fetch` thất bại → nhãn trạng thái chuyển đỏ **"mất kết nối"**.
- Nếu đang gửi tin: nội dung được **trả lại vào ô nhập**, không bị mất.
- Polling vẫn tiếp tục hẹn giờ; khi server chạy lại, lần hỏi kế tiếp thành công và nhãn chuyển xanh. Vì server lưu tin trong RAM, khởi động lại thì lịch sử bị xoá.

### Case 9 – Đường dẫn không tồn tại
`GET /abc.html` → không có route, không có file → `404 Not Found`. `POST /chat/xyz` → không có route; framework đi vào nhánh file tĩnh, MIME không xác định → `404`.

### Case 10 – Lịch sử dài
Khi vượt `MAX_MESSAGES = 200`, tin cũ nhất bị xoá. Vì `id` chỉ **tăng**, không bao giờ dùng lại, nên `since` vẫn đúng: trình duyệt đã có tin 150 chỉ nhận các tin > 150 còn trong list.

---

## 6. Đã kiểm thử

| Kiểm thử | Cách chạy | Kết quả |
|---|---|---|
| Toàn bộ luồng qua TCP raw socket | `tests/chat_flow_sim.py` (client giả lập, mỗi request một kết nối) | `GET /chat.html` 200 (4308 byte, nhiều segment), `GET /css/chat.css` 200, gửi tin 200, request **bị chia 2 segment** 200, tiếng Việt đúng, `since=1` chỉ trả tin 2, input rỗng trả lỗi |
| Giao diện thật trên trình duyệt | Chạy `run_backend_standard` trên Mac, mở `/chat.html` ở **2 tab** (An và Bình) | Hai tab nhắn qua lại được; mỗi tab thấy tin của mình bên phải, của người kia bên trái; tin mới tự hiện sau ~1.5 s; `<b>` hiện dạng chữ. Tên lưu bằng `sessionStorage` (riêng từng tab) nên 2 tab cùng trình duyệt là 2 người khác nhau |
| Chạy raw socket thật trên Linux + trình duyệt máy khác | `start_chatapp.py` | **Chưa chạy** – cần làm trước buổi demo |

---

## 7. Hạn chế và hướng phát triển

| Hạn chế | Nguyên nhân | Hướng cải tiến |
|---|---|---|
| Trễ tới ~1.5 s, nhiều request thừa | Polling | Long polling hoặc giữ kết nối (keep-alive) |
| Mất lịch sử khi khởi động lại | Lưu trong RAM | Ghi ra file / SQLite (thư mục `db/`) |
| Không xác thực người dùng | Chưa làm mục 2.2 | Đăng nhập + cookie (`Set-Cookie`) |
| Bộ nhớ server tăng dần khi chat lâu | `close_connection` chưa xoá `senders` và `buffers` của kết nối đã đóng, mà polling tạo rất nhiều kết nối | Xoá hai mục này trong `close_connection` |
| Handshake xử lý lần lượt từng kết nối | Thiết kế `accept()` của framework | Chấp nhận được với vài người dùng |
| `handle_client` (socket thường) chỉ `recv(1024)` một lần | Code gốc của framework | Dùng `is_complete()` như đường raw |
