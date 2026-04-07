from google.cloud import pubsub_v1
from collections import Counter
import json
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
subscription_id = "car-follow-sub"
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

WINDOW_SIZE = 50

buffers = {}
last_cf_frame = {}

def detect_car_following(window):
    lanes = [w["Lane_ID"] for w in window]
    speeds = [w["v_Vel"] for w in window]
    headways = [w["Time_Headway"] for w in window if w["Time_Headway"] > 0]
    return (
        len(set(lanes)) == 1 and
        (max(speeds) - min(speeds)) < 5 and
        len(headways) > 0 and
        sum(headways) / len(headways) < 8
    )

def get_surrounding(window):
    preceding = Counter(w["Preceding"] for w in window if w["Preceding"] > 0).most_common(1)
    following = Counter(w["Following"] for w in window if w["Following"] > 0).most_common(1)
    return (
        preceding[0][0] if preceding else None,
        following[0][0] if following else None
    )

def callback(message):
    data = json.loads(message.data.decode("utf-8"))
    vid = data["Vehicle_ID"]

    if vid not in buffers:
        buffers[vid] = []

    buffers[vid].append(data)
    buffers[vid] = sorted(buffers[vid], key=lambda x: x["Frame_ID"])
    buffers[vid] = buffers[vid][-100:]

    if len(buffers[vid]) >= WINDOW_SIZE:
        window = buffers[vid][-WINDOW_SIZE:]
        frame_ids = [w["Frame_ID"] for w in window]

        if all(frame_ids[j] + 1 == frame_ids[j + 1] for j in range(len(frame_ids) - 1)):
            if detect_car_following(window):
                last_frame = frame_ids[-1]
                prev = last_cf_frame.get(vid, -9999)

                if last_frame - prev > WINDOW_SIZE:
                    last_cf_frame[vid] = last_frame
                    prec, foll = get_surrounding(window)

                    print(f"[CAR FOLLOWING] Vehicle {vid} | Frames [{frame_ids[0]}–{frame_ids[-1]}] | Preceding: {prec} | Following: {foll}")

                    query = """
                    INSERT INTO scenarios (vehicle_id, scenario, start_frame, end_frame, event_frame, preceding_vehicle, following_vehicle)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """

                    cursor.execute(query, (
                        vid,
                        "car_following",
                        frame_ids[0],
                        frame_ids[-1],
                        last_frame,
			prec,
			foll
                    ))

                    conn.commit()

    message.ack()

print("Car Following Service Running...")

streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)

try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()
