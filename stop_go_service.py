from google.cloud import pubsub_v1
from collections import Counter
import json
import time
import mysql.connector

conn = mysql.connector.connect(
    host="34.130.128.191",
    user="root",
    password="alina123",
    database="traffic",
    auth_plugin='mysql_native_password'
)

cursor = conn.cursor()

project_id = "first-project-485416"
subscription_id = "stop-go-sub"
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

WINDOW_SIZE = 50

buffers = {}
last_stop_go_frame = {}

def detect_stop_go(window):
    speeds = [w["v_Vel"] for w in window]
    accels = [w["v_Acc"] for w in window]
    return (
        min(speeds) < 5 and
        max(speeds) > 15 and
        min(accels) < 0 and
        max(accels) > 0
    )

def get_surrounding(window):
    preceding = Counter(w["Preceding"] for w in window if w["Preceding"] > 0).most_common(1)
    following = Counter(w["Following"] for w in window if w["Following"] > 0).most_common(1)
    return (
        preceding[0][0] if preceding else None,
        following[0][0] if following else None
    )

print("Stop-Go Service Running...")

while True:
    try:
        response = subscriber.pull(
            request={"subscription": subscription_path, "max_messages": 200},
            timeout=10
        )
    except Exception:
        continue

    if not response.received_messages:
        continue

    for msg in response.received_messages:
        data = json.loads(msg.message.data.decode("utf-8"))
        vid = data["Vehicle_ID"]

        if vid not in buffers:
            buffers[vid] = []
        buffers[vid].append(data)
        buffers[vid] = sorted(buffers[vid], key=lambda x: x["Frame_ID"])

        if len(buffers[vid]) >= WINDOW_SIZE:
            for i in range(len(buffers[vid]) - WINDOW_SIZE + 1):
                window = buffers[vid][i:i + WINDOW_SIZE]
                frame_ids = [w["Frame_ID"] for w in window]

                if not all(frame_ids[j] + 1 == frame_ids[j + 1] for j in range(len(frame_ids) - 1)):
                    continue

                if detect_stop_go(window):
                    last_frame = frame_ids[-1]
                    prev = last_stop_go_frame.get(vid, -9999)
                    if last_frame - prev > WINDOW_SIZE:
                        last_stop_go_frame[vid] = last_frame
                        prec, foll = get_surrounding(window)
                        print(
                            f"[STOP-GO] Vehicle {vid} | "
                            f"Frames [{frame_ids[0]}–{frame_ids[-1]}] | "
                            f"Preceding: {prec} | Following: {foll}"
                        )

                        query = """
                        INSERT INTO scenarios (vehicle_id, scenario, start_frame, end_frame, event_frame)
                        VALUES (%s, %s, %s, %s, %s)
                        """

                        cursor.execute(query, (
                            vid,
                            "stop_go",
                            frame_ids[0],
                            frame_ids[-1],
                            last_frame
                        ))

                        conn.commit()

    subscriber.acknowledge(
        request={
            "subscription": subscription_path,
            "ack_ids": [msg.ack_id for msg in response.received_messages]
        }
    )
