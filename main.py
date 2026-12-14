import asyncio
import hashlib
import binascii
import json
import struct
import time
import network
from machine import Pin, PWM, time_pulse_us

# --- Configuration ---
WIFI_SSID = "Tenda317"
WIFI_PASSWORD = "vitthal123@"

SERVO_PIN = 13
TRIG_PIN = 5
ECHO_PIN = 18
BUZZER_PIN = 27

STEP_DEG = 2
MIN_DEG = 0
MAX_DEG = 165
MAX_DIST_CM = 40.0
ALERT_DIST_CM = 15.0   # Buzzer turns ON when object is <= this distance (cm)

# --- Hardware Setup ---
servo = PWM(Pin(SERVO_PIN), freq=50)
trig = Pin(TRIG_PIN, Pin.OUT)
echo = Pin(ECHO_PIN, Pin.IN)
buzzer = Pin(BUZZER_PIN, Pin.OUT)

trig.value(0)
buzzer.value(0)
paused = False
clients = set()


def set_buzzer(active):
    buzzer.value(1 if active else 0)


def set_servo_angle(angle):
    angle = max(MIN_DEG, min(MAX_DEG, angle))
    # Map 0..180 deg to ~0.5ms..2.4ms pulse width at 50Hz (20,000us period)
    pulse_us = 500 + (angle / 180.0) * 1900
    duty_u16 = int((pulse_us / 20000.0) * 65535)
    servo.duty_u16(duty_u16)


def measure_distance_once():
    trig.value(0)
    time.sleep_us(5)
    trig.value(1)
    time.sleep_us(10)
    trig.value(0)

    duration_us = time_pulse_us(echo, 1, 25000)
    if duration_us <= 0:
        return None
    dist_cm = (duration_us * 0.0343) / 2.0
    if dist_cm < 1.5 or dist_cm > MAX_DIST_CM:
        return None
    return round(dist_cm, 1)


def get_filtered_distance(samples=3):
    readings = []
    for _ in range(samples):
        d = measure_distance_once()
        if d is not None:
            readings.append(d)
        time.sleep_ms(8)
    if not readings:
        return None
    readings.sort()
    return readings[len(readings) // 2]


def connect_wifi():
    wlan = network.WLAN(network.STA_IF)
    wlan.active(True)
    if not wlan.isconnected():
        wlan.connect(WIFI_SSID, WIFI_PASSWORD)
        for _ in range(40):
            if wlan.isconnected():
                break
            time.sleep_ms(500)
    ip = wlan.ifconfig()[0] if wlan.isconnected() else "0.0.0.0"
    print("Wi-Fi IP:", ip)
    return ip


# --- Minimal Async HTTP + WebSocket Server ---
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def make_ws_frame(payload_str):
    data = payload_str.encode("utf-8")
    length = len(data)
    header = bytearray([0x81])
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header.extend(struct.pack("!H", length))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", length))
    return bytes(header) + data


async def read_ws_text(reader):
    hdr = await reader.readexactly(2)
    b1, b2 = hdr[0], hdr[1]
    masked = bool(b2 & 0x80)
    length = b2 & 0x7F
    if length == 126:
        length = struct.unpack("!H", await reader.readexactly(2))[0]
    elif length == 127:
        length = struct.unpack("!Q", await reader.readexactly(8))[0]
    mask = await reader.readexactly(4) if masked else b""
    body = bytearray(await reader.readexactly(length))
    if masked:
        for i in range(length):
            body[i] ^= mask[i % 4]
    return bytes(body).decode("utf-8", "ignore")


async def broadcast(payload_dict):
    if not clients:
        return
    frame = make_ws_frame(json.dumps(payload_dict))
    dead = []
    for writer in list(clients):
        try:
            writer.write(frame)
            await writer.drain()
        except Exception:
            dead.append(writer)
    for w in dead:
        clients.discard(w)
        try:
            w.close()
        except Exception:
            pass


async def handle_client(reader, writer):
    global paused
    try:
        req_line = await reader.readline()
        if not req_line:
            writer.close()
            return
        parts = req_line.decode("utf-8", "ignore").split(" ")
        path = parts[1] if len(parts) > 1 else "/"

        headers = {}
        while True:
            line = await reader.readline()
            if not line or line == b"\r\n":
                break
            text = line.decode("utf-8", "ignore").strip()
            if ":" in text:
                k, v = text.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        if path == "/ws" and "sec-websocket-key" in headers:
            key = headers["sec-websocket-key"]
            accept = binascii.b2a_base64(
                hashlib.sha1((key + WS_GUID).encode()).digest()
            ).decode().strip()
            resp = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
            )
            writer.write(resp.encode())
            await writer.drain()
            clients.add(writer)

            writer.write(make_ws_frame(json.dumps({"paused": paused})))
            await writer.drain()

            while True:
                msg = await read_ws_text(reader)
                if msg == "toggle":
                    paused = not paused
                    if paused:
                        set_buzzer(False)
                    await broadcast({"paused": paused})
        else:
            try:
                with open("radar_ui.html", "r") as f:
                    html = f.read()
                body = html.encode("utf-8")
                hdr = (
                    "HTTP/1.1 200 OK\r\n"
                    "Content-Type: text/html; charset=utf-8\r\n"
                    f"Content-Length: {len(body)}\r\n"
                    "Connection: close\r\n\r\n"
                )
                writer.write(hdr.encode("utf-8") + body)
                await writer.drain()
            except OSError:
                writer.write(b"HTTP/1.1 404 Not Found\r\n\r\nMissing radar_ui.html")
                await writer.drain()
    except Exception:
        pass
    finally:
        clients.discard(writer)
        try:
            writer.close()
        except Exception:
            pass


async def radar_loop():
    angle = MIN_DEG
    direction = STEP_DEG
    prev_paused = paused

    while True:
        if paused != prev_paused:
            prev_paused = paused
            if paused:
                set_buzzer(False)
            await broadcast({"paused": paused})

        if not paused:
            set_servo_angle(angle)
            await asyncio.sleep_ms(35)
            dist = get_filtered_distance(samples=3)

            detected = (dist is not None) and (dist <= ALERT_DIST_CM)
            set_buzzer(detected)

            await broadcast({
                "angle": angle,
                "dist": dist,
                "detected": detected,
                "paused": paused,
            })

            angle += direction
            if angle >= MAX_DEG:
                angle = MAX_DEG
                direction = -STEP_DEG
            elif angle <= MIN_DEG:
                angle = MIN_DEG
                direction = STEP_DEG
        else:
            set_buzzer(False)
            await asyncio.sleep_ms(100)


async def main():
    ip = connect_wifi()
    set_servo_angle(90)
    asyncio.create_task(asyncio.start_server(handle_client, "0.0.0.0", 80))
    asyncio.create_task(radar_loop())
    print(f"Open http://{ip}/ in your browser")
    while True:
        await asyncio.sleep(10)


try:
    asyncio.run(main())
finally:
    set_buzzer(False)
    servo.deinit()