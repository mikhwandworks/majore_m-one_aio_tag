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

# ID device yang dikirim di payload
DEVICE_NAME = "CustomTag_M-ONE_AIO"

# MQTT topic
TOPIC_LOCATION = f"device/{DEVICE_NAME}/location"

# MQTT client ID
MQTT_CLIENT_ID = f"Publisher-{DEVICE_NAME}"

# Nama script GoogleFindMyTools
MAIN_SCRIPT = "main.py"

# Interval pengambilan lokasi
PUBLISH_INTERVAL = 20


# ============================================================
# AMBIL DATA LOKASI DARI main.py
# ============================================================

def get_location():

    try:
        print()
        print("========================================")
        print("Menjalankan main.py...")
        print("========================================")

        # Sama dengan:
        #
        # echo 2 | python3 main.py
        #

        result = subprocess.run(
            ["python3", MAIN_SCRIPT],
            input="2\n",
            text=True,
            capture_output=True,
            timeout=120
        )

        # Ambil stdout
        output = result.stdout

        # Tampilkan output main.py
        print(output)

        # ====================================================
        # REGEX UNTUK MENCARI DATA LOKASI
        # ====================================================

        pattern = re.compile(
            r"Latitude:\s*([-+]?\d+(?:\.\d+)?).*?"
            r"Longitude:\s*([-+]?\d+(?:\.\d+)?).*?"
            r"Time:\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})",
            re.DOTALL
        )

        matches = pattern.findall(output)

        # Tidak ada lokasi
        if not matches:
            print("Tidak menemukan data lokasi.")
            return None

        print(f"Ditemukan {len(matches)} data lokasi.")

        # ====================================================
        # PARSE SEMUA DATA
        # ====================================================

        locations = []

        for latitude, longitude, time_string in matches:

            try:

                # Parse waktu
                dt = datetime.strptime(
                    time_string,
                    "%Y-%m-%d %H:%M:%S"
                )

                # Waktu dari GoogleFindMyTools adalah WIB
                dt = dt.replace(
                    tzinfo=ZoneInfo("Asia/Jakarta")
                )

                # Convert ke Unix timestamp
                timestamp = int(dt.timestamp())

                location = {
                    "latitude": float(latitude),
                    "longitude": float(longitude),
                    "time": time_string,
                    "timestamp": timestamp
                }

                locations.append(location)

            except Exception as e:

                print(
                    f"Gagal parsing lokasi: "
                    f"{latitude}, "
                    f"{longitude}, "
                    f"{time_string}"
                )

                print(f"Error: {e}")

        # ====================================================
        # CEK DATA VALID
        # ====================================================

        if not locations:

            print("Tidak ada data lokasi yang valid.")

            return None

        # ====================================================
        # PILIH TIMESTAMP PALING BARU
        # ====================================================

        latest = max(
            locations,
            key=lambda x: x["timestamp"]
        )

        # ====================================================
        # TAMPILKAN DATA TERBARU
        # ====================================================

        print()
        print("----------------------------------------")
        print("DATA LOKASI TERBARU")
        print("----------------------------------------")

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

        print("----------------------------------------")

        return latest

    except subprocess.TimeoutExpired:

        print("ERROR: main.py timeout.")

        return None

    except Exception as e:

        print(f"ERROR menjalankan main.py: {e}")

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
        print("========================================")
        print("MQTT CONNECTED")
        print("========================================")

        print(
            f"Broker : {BROKER_ADDRESS}:{PORT}"
        )

        print(
            f"Device : {DEVICE_NAME}"
        )

        print(
            f"Topic  : {TOPIC_LOCATION}"
        )

        print("========================================")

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
        f"MQTT published successfully "
        f"(mid={mid})"
    )


# ============================================================
# MAIN
# ============================================================

def main():

    # ========================================================
    # BUAT MQTT CLIENT
    # ========================================================

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=MQTT_CLIENT_ID
    )

    client.on_connect = on_connect
    client.on_publish = on_publish

    # ========================================================
    # CONNECT KE MQTT BROKER
    # ========================================================

    print(
        f"Connecting to MQTT broker "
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

    # Jalankan MQTT network loop
    client.loop_start()

    # ========================================================
    # LOOP PENGAMBILAN DATA
    # ========================================================

    try:

        while True:

            # ------------------------------------------------
            # Ambil lokasi
            # ------------------------------------------------

            data = get_location()

            # ------------------------------------------------
            # Jika berhasil
            # ------------------------------------------------

            if data is not None:

                # ============================================
                # BUAT PAYLOAD
                # ============================================

                payload = {
                    "client_id": DEVICE_NAME,
                    "latitude": data["latitude"],
                    "longitude": data["longitude"],
                    "timestamp": data["timestamp"]
                }

                # Convert dictionary ke JSON
                json_payload = json.dumps(
                    payload,
                    separators=(",", ":")
                )

                # ============================================
                # PUBLISH MQTT
                # ============================================

                print()
                print("----------------------------------------")
                print("PUBLISH MQTT")
                print("----------------------------------------")

                print(
                    f"Topic   : {TOPIC_LOCATION}"
                )

                print(
                    f"Payload : {json_payload}"
                )

                print("----------------------------------------")

                result = client.publish(
                    TOPIC_LOCATION,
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
                    "Tidak ada lokasi yang dipublish."
                )

            # ------------------------------------------------
            # Tunggu
            # ------------------------------------------------

            print()
            print(
                f"Menunggu {PUBLISH_INTERVAL} detik..."
            )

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