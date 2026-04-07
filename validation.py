import mysql.connector

conn = mysql.connector.connect(
    host="34.130.128.191",
    user="root",
    password="alina123",
    database="traffic"
)

cursor = conn.cursor()

cursor.execute("""
SELECT scenario, COUNT(*) 
FROM scenarios 
GROUP BY scenario
""")

results = cursor.fetchall()

print("Detected scenarios:")
for row in results:
    print(row)

conn.close()
