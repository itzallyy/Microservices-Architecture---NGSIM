from google.cloud import pubsub_v1
from collections import Counter
import json
import time
import mysql.connector

project_id = "first-project-485416"
subscription_id = "lane-change-sub"
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

WINDOW_SIZE = 50
LANE_CHANGE_COOLDOWN = 50

buffers = {}
last_lc_anchor = {}
detected_lc_keys = set()

try:
    conn = mysql.connector.connect(
        host="34.130.128.191",
        user="root",
        password="alina123",
        database="traffic",
        auth_plugin='mysql_native_password'
    )
    cursor = conn.cursor()
    print("DB connection successful")
except Exception as e:
    print(f"DB connection failed: {e}")
    conn = None
    cursor = None

def find_lane_change_anchor(window):
    lane_ids = [row["Lane_ID"] for row in window]
    lateral_positions = [row["Local_X"] for row in window]

    if len(set(lane_ids)) <= 1:
        return None

    if abs(max(lateral_positions) - min(lateral_positions)) < 6:
        return None

    for j in range(1, len(window)):
        if window[j]["Lane_ID"] != window[j - 1]["Lane_ID"]:
            anchor_frame = window[j]["Frame_ID"]
            from_lane = window[j - 1]["Lane_ID"]
            to_lane = window[j]["Lane_ID"]
            return (anchor_frame, from_lane, to_lane)

    return None

def get_surrounding(window):
    preceding = Counter(w["Preceding"] for w in window if w["Preceding"] > 0).most_common(1)
    following = Counter(w["Following"] for w in window if w["Following"] > 0).most_common(1)
    return (
        preceding[0][0] if preceding else None,
        following[0][0] if following else None
    )

print("Lane Change Service Running...")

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
        try:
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

                    lc = find_lane_change_anchor(window)
                    if lc:
                        anchor_frame, from_lane, to_lane = lc
                        event_key = (vid, anchor_frame, from_lane, to_lane)
                        prev = last_lc_anchor.get(vid, -9999)

                        if event_key not in detected_lc_keys:
                            if abs(anchor_frame - prev) > LANE_CHANGE_COOLDOWN:
                                detected_lc_keys.add(event_key)
                                last_lc_anchor[vid] = anchor_frame
                                prec, foll = get_surrounding(window)
                                print(
                                    f"[LANE CHANGE] Vehicle {vid} | "
                                    f"Lane {from_lane}→{to_lane} | "
                                    f"Frames [{frame_ids[0]}–{frame_ids[-1]}] | "
                                    f"Preceding: {prec} | Following: {foll}"
                                )

                                if cursor and conn:
                                    try:
                                        query = """
                                        INSERT INTO scenarios (vehicle_id, scenario, start_frame, end_frame, lane_from, lane_to, preceding_vehicle, following_vehicle)
                                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                                        """
                                        cursor.execute(query, (
                                            vid,
                                            "lane_change",
                                            frame_ids[0],
                                            frame_ids[-1],
                                            from_lane,
                                            to_lane,
                                            prec,
                                            foll
                                        ))
                                        conn.commit()
                                    except Exception as e:
                                        print(f"DB insert failed: {e}")
        except Exception as e:
            print(f"Message processing error: {e}")

    subscriber.acknowledge(
        request={
            "subscription": subscription_path,
            "ack_ids": [msg.ack_id for msg in response.received_messages]
        }
    )
