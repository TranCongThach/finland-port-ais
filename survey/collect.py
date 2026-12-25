"""Thu AIS (MQTT) và port-calls (REST) của Digitraffic Marine, lưu nguyên dữ liệu gốc.

    uv run python -m survey.collect --hours 24
    uv run python -m survey.collect --minutes 5
    uv run python -m survey.collect --resume data/<lần_thu>

Mỗi lần thu là một thư mục data/<thời_điểm_UTC>/:
  run.json, events.ndjson, gaps.ndjson, heartbeat.json
  ais/*.ndjson.gz        mỗi dòng: recv_ts, topic, payload (chuỗi gốc)
  port_calls/*.json.gz   phản hồi REST gốc, tên file là thời điểm nhận
  reference/*.json.gz    vessels và ports tải một lần
"""
import argparse
import fcntl
import gzip
import json
import os
import queue
import random
import signal
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import paho.mqtt.client as mqtt

ROOT = Path(__file__).resolve().parent.parent
APP = os.environ.get("DIGITRAFFIC_USER") or "port-ais-survey/0.1"  # không đưa thông tin cá nhân vào đây
MQTT_HOST, MQTT_PORT = "meri.digitraffic.fi", 443
TOPICS = ["vessels-v2/+/location", "vessels-v2/+/metadata", "vessels-v2/status"]
REST = "https://meri.digitraffic.fi/api/"

STALL_S = 60                            # topic status đến đều nên im lặng 60s nghĩa là kết nối đã chết
CONNECT_TIMEOUT_S = 30
GAP_MIN_S = 5                           # khoảng ngắn hơn (như lúc khởi động) không tính là mất dữ liệu
BACKOFF_MIN_S, BACKOFF_MAX_S = 15, 300  # Digitraffic giới hạn 5 kết nối MQTT/phút/IP
HEARTBEAT_S = 10
PORT_CALLS_EVERY_S, PORT_CALLS_RETRY_S = 600, 60


def now() -> datetime:
    return datetime.now(UTC)


def backoff(attempt: int) -> float:
    return min(BACKOFF_MAX_S, BACKOFF_MIN_S * 2 ** min(attempt, 10)) * random.uniform(1.0, 1.2)


class Journal:
    def __init__(self, run_dir: Path):
        self.dir, self.lock = run_dir, threading.Lock()

    def _append(self, name, rec):
        with self.lock, open(self.dir / name, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def event(self, kind, **kw):
        self._append("events.ndjson", {"ts": now().isoformat(), "kind": kind, **kw})
        print(f"{now():%H:%M:%S}Z {kind} {kw or ''}", flush=True)

    def gap(self, start, end, reason):
        sec = round((end - start).total_seconds(), 1)
        self._append("gaps.ndjson", {"start": start.isoformat(), "end": end.isoformat(),
                                     "seconds": sec, "reason": reason})
        print(f"{now():%H:%M:%S}Z MẤT DỮ LIỆU {sec}s ({reason})", flush=True)


class RawWriter:
    """Mỗi giờ một file gzip mới, không ghi nối vào file cũ (có thể đã bị cắt dở khi kill)."""

    def __init__(self, out: Path):
        self.dir, self.hour, self.f, self.flushed = out, None, None, 0.0

    def write(self, ts: datetime, topic: str, payload: str):
        hour = ts.strftime("%Y%m%dT%H")
        if hour != self.hour:
            self.close()
            self.f = gzip.open(self.dir / f"{ts:%Y%m%dT%H%M%S%f}Z.ndjson.gz", "xt", encoding="utf-8")
            self.hour = hour
        self.f.write(json.dumps({"recv_ts": ts.isoformat(), "topic": topic, "payload": payload},
                                ensure_ascii=False) + "\n")
        if time.monotonic() - self.flushed > 5:
            self.f.flush()
            self.flushed = time.monotonic()

    def close(self):
        if self.f:
            self.f.close()
        self.f = self.hour = None


def mqtt_client(q: queue.Queue):
    """Client paho chỉ đẩy sự kiện vào hàng đợi; việc kết nối lại do AisCollector quản lý."""
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"{APP}; {uuid.uuid4()}",
                    transport="websockets", reconnect_on_failure=False)
    c.tls_set()
    c.ws_set_options(path="/mqtt")
    c.connect_timeout = CONNECT_TIMEOUT_S

    def on_connect(client, _u, _f, rc, _p):
        if rc.is_failure:
            q.put(("down", now(), f"kết nối bị từ chối: {rc}"))
        else:
            client.subscribe([(t, 0) for t in TOPICS])

    def on_subscribe(_c, _u, _mid, codes, _p):
        bad = [str(r) for r in codes if r.is_failure]
        q.put(("down", now(), f"đăng ký thất bại: {bad}") if bad else ("up", now(), None))

    c.on_connect, c.on_subscribe = on_connect, on_subscribe
    c.on_disconnect = lambda _c, _u, _f, rc, _p: q.put(("down", now(), f"ngắt kết nối: {rc}"))
    c.on_message = lambda _c, _u, m: q.put(("msg", now(), (m.topic, m.payload)))
    return c


class AisCollector:
    def __init__(self, run_dir, journal, ends_at, last_alive, stop, factory=mqtt_client):
        self.journal, self.ends_at, self.stop, self.factory = journal, ends_at, stop, factory
        self.writer = RawWriter(run_dir / "ais")
        self.last_alive = last_alive       # lần cuối chắc chắn còn nhận được dữ liệu
        self.down_reason = "chưa kết nối"  # None khi đang kết nối tốt
        self.count = 0

    def _running(self):
        return not self.stop.is_set() and now() < self.ends_at

    def run(self):
        attempt = 0
        try:
            while self._running():
                t0 = time.monotonic()
                reason = self._session()
                if reason is None:
                    break
                if self.down_reason is None:
                    self.down_reason = reason
                self.journal.event("disconnected", reason=reason)
                attempt = 0 if time.monotonic() - t0 > 120 else attempt + 1
                left = (self.ends_at - now()).total_seconds()
                self.stop.wait(max(0, min(backoff(attempt), left)))
        finally:
            end = min(now(), self.ends_at)
            if self.down_reason is not None and end > self.last_alive:
                self.journal.gap(self.last_alive, end, self.down_reason)
                self.last_alive = end
            self.writer.close()

    def _session(self) -> str | None:
        """Một kết nối. Trả về lý do nếu đứt, None nếu hết giờ hoặc được yêu cầu dừng."""
        q = queue.Queue()
        client = self.factory(q)
        try:
            try:
                client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
            except (OSError, ValueError, mqtt.WebsocketConnectionError) as e:
                return f"{type(e).__name__}: {e}"[:300]
            client.loop_start()
            quiet_since = time.monotonic()
            while self._running():
                if time.monotonic() - quiet_since > STALL_S:
                    return f"không có tin nào trong {STALL_S}s"
                try:
                    kind, ts, data = q.get(timeout=0.5)
                except queue.Empty:
                    continue
                if kind == "down":
                    return data
                quiet_since = time.monotonic()
                if self.down_reason is not None:  # tin đầu tiên có thể đến trước xác nhận đăng ký
                    if (ts - self.last_alive).total_seconds() > GAP_MIN_S:
                        self.journal.gap(self.last_alive, ts, self.down_reason)
                    self.last_alive, self.down_reason = max(self.last_alive, ts), None
                if kind == "up":
                    self.journal.event("subscribed")
                else:
                    topic, payload = data
                    self.writer.write(ts, topic, payload.decode("utf-8", "replace"))
                    self.last_alive = max(self.last_alive, ts)
                    self.count += 1
            return None
        finally:
            client.on_disconnect = None
            client.disconnect()
            client.loop_stop()


def fetch_gz(path: str, params: dict | None = None) -> bytes:
    """GET, kiểm tra là JSON hợp lệ rồi trả về nội dung nén gzip."""
    url = REST + path + ("?" + urllib.parse.urlencode(params) if params else "")
    req = urllib.request.Request(url, headers={"Accept-Encoding": "gzip", "Digitraffic-User": APP,
                                               "User-Agent": APP})
    with urllib.request.urlopen(req, timeout=60) as r:
        body = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            json.loads(gzip.decompress(body))
            return body
    json.loads(body)
    return gzip.compress(body)


def save(path: Path, data: bytes):
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def poll_rest(run_dir, journal, ends_at, stop):
    """port-calls mỗi 10 phút; vessels và ports một lần. Lỗi thì thử lại sau 1 phút."""
    first = True
    while not stop.is_set() and now() < ends_at:
        wait = PORT_CALLS_EVERY_S
        try:
            # Tham số from lọc theo lúc bản ghi được cập nhật. Lần đầu lấy 7 ngày để có cả
            # tàu đang nằm cảng; sau đó 2 ngày là đủ để bù các lần tải lỗi.
            since = now() - timedelta(days=7 if first else 2)
            body = fetch_gz("port-call/v1/port-calls", {"from": since.strftime("%Y-%m-%dT%H:%M:%S.000Z")})
            save(run_dir / "port_calls" / f"{now():%Y%m%dT%H%M%S}Z.json.gz", body)
            journal.event("port_calls", records=len(json.loads(gzip.decompress(body))["portCalls"]))
            first = False
        except Exception as e:  # một lần tải lỗi không được làm dừng việc thu AIS
            journal.event("port_calls_error", error=f"{type(e).__name__}: {e}"[:300])
            wait = PORT_CALLS_RETRY_S
        for name, path in (("vessels", "ais/v1/vessels"), ("ports", "port-call/v1/ports")):
            f = run_dir / "reference" / f"{name}.json.gz"
            if f.exists():
                continue
            try:
                save(f, fetch_gz(path))
            except Exception as e:
                journal.event("reference_error", name=name, error=f"{type(e).__name__}: {e}"[:300])
        stop.wait(max(0, min(wait, (ends_at - now()).total_seconds())))


def heartbeat(run_dir, ais, stop):
    """Lưu mốc sống cuối để nếu bị kill thì vẫn tính được khoảng mất dữ liệu."""
    n = 0
    while not stop.is_set():
        write_heartbeat(run_dir, ais)
        if n % 6 == 0:
            print(f"{now():%H:%M:%S}Z đã nhận {ais.count} tin", flush=True)
        n += 1
        stop.wait(HEARTBEAT_S)


def write_heartbeat(run_dir, ais):
    save(run_dir / "heartbeat.json", json.dumps({"last_alive": ais.last_alive.isoformat()}).encode())


def lock_run(run_dir: Path):
    """Chặn hai tiến trình cùng ghi vào một lần thu. Khóa tự nhả khi tiến trình kết thúc."""
    f = open(run_dir / ".lock", "w")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"Đã có tiến trình khác đang thu vào {run_dir}.")
    return f


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--minutes", type=float, help="thay cho --hours khi chạy thử")
    ap.add_argument("--resume", type=Path, metavar="THƯ_MỤC", help="thu tiếp lần thu bị dừng giữa chừng")
    a = ap.parse_args()

    if a.resume:
        run_dir = a.resume
        meta = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    else:
        start = now()
        length = timedelta(minutes=a.minutes) if a.minutes else timedelta(hours=a.hours)
        run_dir = ROOT / "data" / f"{start:%Y%m%dT%H%M%SZ}"
        for d in ("ais", "port_calls", "reference"):
            (run_dir / d).mkdir(parents=True)
        meta = {"source": "digitraffic-marine", "started_at": start.isoformat(),
                "ends_at": (start + length).isoformat(), "topics": TOPICS}
        (run_dir / "run.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    ends_at = datetime.fromisoformat(meta["ends_at"])
    if now() >= ends_at:
        sys.exit("Lần thu này đã hết giờ.")
    lock = lock_run(run_dir)  # giữ tham chiếu để khóa còn hiệu lực

    hb = run_dir / "heartbeat.json"
    last = json.loads(hb.read_text())["last_alive"] if hb.exists() else meta["started_at"]
    stop, journal = threading.Event(), Journal(run_dir)
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: stop.set())
    ais = AisCollector(run_dir, journal, ends_at, datetime.fromisoformat(last), stop)
    if a.resume:
        ais.down_reason = "tiến trình bị dừng"
    print(f"Ghi vào {run_dir}, kết thúc {ends_at.astimezone():%d/%m %H:%M} giờ máy", flush=True)
    done = threading.Event()  # dừng các luồng phụ sau khi luồng AIS xong
    threads = [threading.Thread(target=poll_rest, args=(run_dir, journal, ends_at, stop)),
               threading.Thread(target=heartbeat, args=(run_dir, ais, done))]
    for t in threads:
        t.start()
    try:
        ais.run()
    finally:
        early = stop.is_set()
        stop.set()
        done.set()
        for t in threads:
            t.join()
        write_heartbeat(run_dir, ais)
        lock.close()
    print(f"Xong, {ais.count} tin." + (f" Dừng sớm; thu tiếp bằng --resume '{run_dir}'" if early else ""))
    print(f"Báo cáo: uv run python -m survey.report '{run_dir}'")


if __name__ == "__main__":
    main()
