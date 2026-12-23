"""画廊静态服务器：后台启动 / 停止，超过一段时间没有请求就自动关闭。

用法（仅需 Python 3）:
  python server.py start   # 后台启动并打开浏览器
  python server.py stop    # 停止本服务
  python server.py run     # 前台运行（调试用，Ctrl+C 退出）
可选: --port 8000  --idle-minutes 60  --no-browser

端口被其他程序占用时自动往后换（最多尝试 20 个）；本服务已在运行或正在启动时不重复启动，直接打开页面。
"""
import argparse
import concurrent.futures
import contextlib
import functools
import hashlib
import http.client
import http.server
import os
import socket
import subprocess
import sys
import threading
import time
import webbrowser

if os.name == "nt":
    import msvcrt
else:
    import fcntl

ROOT = os.path.dirname(os.path.abspath(__file__))
HOST = "127.0.0.1"
LOG_PATH = os.path.join(ROOT, "server.log")
LOCK_PATH = os.path.join(ROOT, "server.lock")
PORT_TRIES = 20
PING_PATH = "/__gallery__/ping"
STOP_PATH = "/__gallery__/stop"
# 停止请求必须带这个头：网页跨域带自定义头会先发预检，本服务不应答预检，
# 所以浏览器里打开的其他网站没法关掉本服务。
STOP_HEADER = "X-Gallery-Stop"
# 带上目录指纹：另一份拷贝（如 git worktree）起的服务不算"自己"
SIGNATURE = "live2d-gallery:" + hashlib.sha1(os.path.normcase(ROOT).encode()).hexdigest()[:12]


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    # Windows 上开启地址复用会让两个进程同时绑定同一端口
    allow_reuse_address = os.name != "nt"

    def __init__(self, *args):
        super().__init__(*args)
        self.lock = threading.Lock()
        self.active = 0
        self.last_request = time.monotonic()

    def idle_seconds(self):
        """正在传输时视为不空闲。"""
        with self.lock:
            return 0 if self.active else time.monotonic() - self.last_request


class Handler(http.server.SimpleHTTPRequestHandler):
    def _tracked(self, method):
        with self.server.lock:
            self.server.active += 1
        try:
            method()
        finally:
            with self.server.lock:
                self.server.active -= 1
                self.server.last_request = time.monotonic()

    def _reply(self, text):
        body = text.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == PING_PATH:  # 状态探测不算访问，不重置空闲计时
            self._reply(SIGNATURE)
        else:
            self._tracked(super().do_GET)

    def do_HEAD(self):
        self._tracked(super().do_HEAD)

    def do_POST(self):
        if self.path != STOP_PATH or not self.headers.get(STOP_HEADER):
            self.send_error(404)
            return
        self._reply("stopping")
        threading.Thread(target=self.server.shutdown, daemon=True).start()


def run(port, idle_minutes):
    handler = functools.partial(Handler, directory=ROOT)
    with Server((HOST, port), handler) as httpd:
        def watchdog():
            limit = idle_minutes * 60
            while httpd.idle_seconds() < limit:
                time.sleep(min(10, max(1, limit / 10)))
            print(f"超过 {idle_minutes:g} 分钟没有请求，自动关闭", flush=True)
            httpd.shutdown()

        threading.Thread(target=watchdog, daemon=True).start()
        print(f"服务已启动 http://{HOST}:{port}/（空闲 {idle_minutes:g} 分钟后关闭）", flush=True)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
    print("服务已停止", flush=True)


def request(port, method, path, headers=None):
    """返回响应正文；端口没有服务时返回 None。直连回环地址，不受系统代理影响。"""
    conn = http.client.HTTPConnection(HOST, port, timeout=3)
    try:
        conn.request(method, path, headers=headers or {})
        return conn.getresponse().read().decode("utf-8", "replace")
    except (OSError, http.client.HTTPException):
        return None
    finally:
        conn.close()


def own_ports(port):
    """返回从 port 起的候选端口中，正在运行本服务的那些。并发探测，避免逐个等超时。"""
    ports = range(port, min(port + PORT_TRIES, 65536))
    with concurrent.futures.ThreadPoolExecutor(len(ports)) as pool:
        replies = pool.map(lambda p: request(p, "GET", PING_PATH), ports)
        return [p for p, reply in zip(ports, replies) if reply == SIGNATURE]


def is_free(port):
    # Windows 上别的程序监听 0.0.0.0 时，绑定 127.0.0.1 仍会成功，所以要先试着连一下
    try:
        socket.create_connection((HOST, port), timeout=0.5).close()
        return False
    except OSError:
        pass
    with socket.socket() as sock:
        if os.name != "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((HOST, port))
        except OSError:  # 已被占用，或属于系统保留端口
            return False
    return True


@contextlib.contextmanager
def start_lock():
    """同一时间只允许一个启动流程。进程退出时系统自动释放锁，不会残留。"""
    with open(LOCK_PATH, "a") as f:
        deadline = time.monotonic() + 30
        waiting = False
        while True:
            try:
                if os.name == "nt":
                    f.seek(0)
                    msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() > deadline:
                    sys.exit("另一个启动流程长时间没有结束，请稍后重试")
                if not waiting:
                    print("服务正在启动中，等待完成…", flush=True)
                    waiting = True
                time.sleep(0.2)
        try:
            yield
        finally:
            if os.name == "nt":
                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)


def launch(port, idle_minutes):
    cmd = [sys.executable, "-u", os.path.abspath(__file__), "run",
           "--port", str(port), "--idle-minutes", str(idle_minutes)]
    if os.name == "nt":
        detach = {"creationflags": subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP}
    else:
        detach = {"start_new_session": True}
    with open(LOG_PATH, "w", encoding="utf-8") as log:
        proc = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                env={**os.environ, "PYTHONIOENCODING": "utf-8"}, **detach)
    deadline = time.monotonic() + 10
    while request(port, "GET", PING_PATH) != SIGNATURE:
        if proc.poll() is not None or time.monotonic() > deadline:
            sys.exit(f"启动失败，详见 {LOG_PATH}")
        time.sleep(0.2)


def start(port, idle_minutes, browser):
    with start_lock():
        running = own_ports(port)
        if running:
            url = f"http://{HOST}:{running[0]}/"
            print(f"服务已经在运行: {url}")
        else:
            end = min(port + PORT_TRIES, 65536)
            chosen = next((p for p in range(port, end) if is_free(p)), None)
            if chosen is None:
                sys.exit(f"端口 {port}-{end - 1} 都被占用，请换一个起始端口: --port <端口>")
            if chosen != port:
                print(f"端口 {port} 被占用，改用 {chosen}")
            launch(chosen, idle_minutes)
            url = f"http://{HOST}:{chosen}/"
            print(f"服务已启动: {url}（空闲 {idle_minutes:g} 分钟后自动关闭）")
    if browser:
        webbrowser.open(url)


def stop(port):
    with start_lock():  # 正在启动时，等它起来再停
        running = own_ports(port)
        if not running:
            print("服务没有在运行")
            return
        for p in running:
            request(p, "POST", STOP_PATH, {STOP_HEADER: "1"})
            deadline = time.monotonic() + 10
            while request(p, "GET", PING_PATH) is not None:
                if time.monotonic() > deadline:
                    sys.exit("停止超时")
                time.sleep(0.2)
            print(f"服务已停止（端口 {p}）")


def main():
    ap = argparse.ArgumentParser(description="画廊静态服务器")
    ap.add_argument("command", choices=["start", "stop", "run"])
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--idle-minutes", type=float, default=60)
    ap.add_argument("--no-browser", action="store_true")
    a = ap.parse_args()
    if a.command == "start":
        start(a.port, a.idle_minutes, not a.no_browser)
    elif a.command == "stop":
        stop(a.port)
    else:
        run(a.port, a.idle_minutes)


if __name__ == "__main__":
    main()
