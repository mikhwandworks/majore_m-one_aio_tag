import subprocess
import re
import json
import time

import paho.mqtt.client as mqtt

from datetime import datetime
from zoneinfo import ZoneInfo


# ============================================================
# KONFIGURASI
# ============================================================

BROKER_ADDRESS = "broker.hivemq.com"
PORT = 1883

# main.py
MAIN_SCRIPT = "main.py"

# Tracker mulai dari nomor berapa
# Nomor 1 = POCO F5
# Kita hanya ingin GoogleFindMyTools tracker mulai nomor 2
START_DEVICE_NUMBER = 2

# Interval setelah semua device selesai diproses
PUBLISH_INTERVAL = 30


# ============================================================
# MQTT
# ============================================================

MQTT_CLIENT_ID = "Multi-Geo-Publisher"


# ============================================================
# JALANKAN main.py
# ============================================================

def run_main(device_number=None):

    try:

        print()
        print("==================================================")
        print("MENJALANKAN main.py")
        print("==================================================")

        # Jika device_number diberikan,
        # otomatis masukkan nomor tersebut.
        if device_number is not None:
            user_input = f"{device_number}\n"
        else:
            user_input = ""

        result = subprocess.run(
            ["python3", MAIN_SCRIPT],
            input=user_input,
            text=True,
            capture_output=True,
            timeout=180
        )

        output = result.stdout

        print(output)

        if result.returncode != 0:

            print(
                f"main.py exit code: {result.returncode}"
            )

        return output

    except subprocess.TimeoutExpired:

        print(
            "ERROR: main.py timeout."
        )

        return None

    except Exception as e:

        print(
            f"ERROR menjalankan main.py: {e}"
        )

        return None


# ============================================================
# PARSE DAFTAR TRACKER
# ============================================================

def parse_devices(output):

    devices = []

    if not output:
        return devices

    # Contoh yang dicari:
    #
    # 1. POCO F5: 66f5a907-0000-27ab-914a-582429c2fd40
    # 2. GoogleFindMyTools µC: 6a7765ac-0000-21ef-a206-14c14ee7cea4
    #
    pattern = re.compile(
        r"^\s*(\d+)\.\s+(.+?):\s+([0-9a-fA-F-]{36})\s*$",
        re.MULTILINE
    )

    matches = pattern.findall(output)

    for number, name, device_id in matches:

        number = int(number)

        # Kita hanya ambil tracker mulai nomor 2
        if number < START_DEVICE_NUMBER:
            continue

        device = {
            "number": number,
            "name": name.strip(),
            "device_id": device_id.strip()
        }

        devices.append(device)

    return devices


# ============================================================
# AMBIL LOKASI SATU DEVICE
# ============================================================

def get_location(device_number):

    try:

        print()
        print("--------------------------------------------------")
        print(
            f"REQUEST LOCATION DEVICE #{device_number}"
        )
        print("--------------------------------------------------")

        # Equivalent:
        #
        # echo 2 | python3 main.py
        #

        result = subprocess.run(
            ["python3", MAIN_SCRIPT],
            input=f"{device_number}\n",
            text=True,
            capture_output=True,
            timeout=180
        )

        output = result.stdout

        print(output)

        # ====================================================
        # CARI SEMUA DATA LOKASI
        # ====================================================

        pattern = re.compile(
            r"Latitude:\s*([-+]?\d+(?:\.\d+)?).*?"
            r"Longitude:\s*([-+]?\d+(?:\.\d+)?).*?"
            r"Time:\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})",
            re.DOTALL
        )

        matches = pattern.findall(output)

        if not matches:

            print(
                f"Tidak menemukan lokasi "
                f"untuk device #{device_number}"
            )

            return None

        print(
            f"Ditemukan {len(matches)} data lokasi."
        )

        locations = []

        # ====================================================
        # PARSE SEMUA LOKASI
        # ====================================================

        for latitude, longitude, time_string in matches:

            try:

                # Parse waktu
                dt = datetime.strptime(
                    time_string,
                    "%Y-%m-%d %H:%M:%S"
                )

                # Waktu dari GoogleFindMyTools = WIB
                dt = dt.replace(
                    tzinfo=ZoneInfo("Asia/Jakarta")
                )

                # Convert ke Unix timestamp
                timestamp = int(
                    dt.timestamp()
                )

                locations.append({
                    "latitude": float(latitude),
                    "longitude": float(longitude),
                    "timestamp": timestamp,
                    "time": time_string
                })

            except Exception as e:

                print(
                    f"Gagal parsing lokasi: {e}"
                )

        if not locations:

            return None

        # ====================================================
        # PILIH TIMESTAMP PALING BARU
        # ====================================================

        latest = max(
            locations,
            key=lambda x: x["timestamp"]
        )

        print()
        print(
            "DATA LOKASI TERBARU"
        )

        print(
            f"Latitude : {latest['latitude']}"
        )

        print(
            f"Longitude: {latest['longitude']}"
        )

        print(
            f"Time     : {latest['time']} WIB"
        )

        print(
            f"Timestamp: {latest['timestamp']}"
        )

        return latest

    except subprocess.TimeoutExpired:

        print(
            f"Timeout device #{device_number}"
        )

        return None

    except Exception as e:

        print(
            f"Error device #{device_number}: {e}"
        )

        return None


# ============================================================
# MQTT CALLBACK
# ============================================================

def on_connect(
    client,
    userdata,
    flags,
    reason_code,
    properties=None
):

    if reason_code == 0:

        print()
        print("==================================================")
        print("MQTT CONNECTED")
        print("==================================================")

        print(
            f"Broker: {BROKER_ADDRESS}:{PORT}"
        )

    else:

        print(
            f"MQTT connection failed: {reason_code}"
        )


def on_publish(
    client,
    userdata,
    mid,
    reason_code,
    properties=None
):

    print(
        f"MQTT publish berhasil "
        f"(mid={mid})"
    )


# ============================================================
# PUBLISH SATU DEVICE
# ============================================================

def publish_location(
    client,
    device,
    location
):

    # ========================================================
    # PAYLOAD
    #
    # JANGAN DIUBAH FORMATNYA
    # ========================================================

    payload = {
        "client_id": device["name"],
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "timestamp": location["timestamp"]
    }

    json_payload = json.dumps(
        payload,
        separators=(",", ":"),
        ensure_ascii=False
    )

    # ========================================================
    # TOPIC
    # ========================================================

    topic = (
        f"device/"
        f"{device['name']}/location"
    )

    # ========================================================
    # PUBLISH
    # ========================================================

    print()
    print("==================================================")
    print("PUBLISH MQTT")
    print("==================================================")

    print(
        f"Device : {device['name']}"
    )

    print(
        f"UUID   : {device['device_id']}"
    )

    print(
        f"Topic  : {topic}"
    )

    print(
        f"Payload: {json_payload}"
    )

    print("==================================================")

    result = client.publish(
        topic,
        json_payload,
        qos=1,
        retain=True
    )

    if result.rc != mqtt.MQTT_ERR_SUCCESS:

        print(
            f"Publish gagal: {result.rc}"
        )

    else:

        print(
            "Publish berhasil."
        )


# ============================================================
# MAIN
# ============================================================

def main():

    # ========================================================
    # MQTT CLIENT
    # ========================================================

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=MQTT_CLIENT_ID
    )

    client.on_connect = on_connect
    client.on_publish = on_publish

    # ========================================================
    # CONNECT MQTT
    # ========================================================

    print(
        f"Connecting to MQTT "
        f"{BROKER_ADDRESS}:{PORT}..."
    )

    try:

        client.connect(
            BROKER_ADDRESS,
            PORT,
            keepalive=60
        )

    except Exception as e:

        print(
            f"MQTT connection error: {e}"
        )

        return

    client.loop_start()

    try:

        # ====================================================
        # AMBIL DAFTAR DEVICE
        # ====================================================
        #
        # Kita jalankan main.py tanpa memilih device.
        #
        # Tujuannya hanya membaca daftar tracker.
        #
        # ====================================================

        print()
        print("Mencari daftar tracker...")

        output = run_main()

        if output is None:

            print(
                "Gagal mendapatkan daftar tracker."
            )

            return

        devices = parse_devices(output)

        # ====================================================
        # CEK DEVICE
        # ====================================================

        if not devices:

            print(
                "Tidak menemukan tracker "
                f"mulai nomor {START_DEVICE_NUMBER}."
            )

            return

        print()
        print("==================================================")
        print("TRACKER YANG AKAN DIPROSES")
        print("==================================================")

        for device in devices:

            print(
                f"#{device['number']} "
                f"{device['name']} "
                f"({device['device_id']})"
            )

        print("==================================================")

        # ====================================================
        # LOOP
        # ====================================================

        while True:

            print()
            print()
            print("##################################################")
            print("MEMULAI SIKLUS PENGAMBILAN LOKASI")
            print("##################################################")

            # =================================================
            # PROSES SATU PER SATU
            # =================================================

            for device in devices:

                print()
                print()
                print("**************************************************")

                print(
                    f"DEVICE #{device['number']}: "
                    f"{device['name']}"
                )

                print("**************************************************")

                # ---------------------------------------------
                # Request lokasi
                # ---------------------------------------------

                location = get_location(
                    device["number"]
                )

                # ---------------------------------------------
                # Publish jika berhasil
                # ---------------------------------------------

                if location is not None:

                    publish_location(
                        client,
                        device,
                        location
                    )

                else:

                    print(
                        f"Gagal mendapatkan lokasi "
                        f"device #{device['number']}."
                    )

            # =================================================
            # TUNGGU
            # =================================================

            print()
            print("##################################################")

            print(
                f"Semua device selesai."
            )

            print(
                f"Menunggu {PUBLISH_INTERVAL} detik..."
            )

            print("##################################################")

            time.sleep(
                PUBLISH_INTERVAL
            )

    except KeyboardInterrupt:

        print()
        print("Stopping...")

    finally:

        client.loop_stop()

        client.disconnect()

        print(
            "MQTT disconnected."
        )


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    main()
