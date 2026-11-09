from daemon.request import Request, is_complete

req = Request()
req.prepare("POST /login HTTP/1.1\r\nHost: a\r\nContent-Length: 5\r\n\r\nabcde", routes={})
assert req.method == "POST" and req.path == "/login"
assert req.headers["content-length"] == "5"      # prepare_headers đổi tên header về chữ thường
assert req.body == "abcde"