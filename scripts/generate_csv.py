from datetime import datetime
import csv
import os

today = datetime.now().strftime("%Y%m%d")

output_dir = "../data/incoming"

os.makedirs(output_dir, exist_ok=True)

for i in range(1, 6):
    station_id = f"ST{i:03d}"
    filename = f"{station_id}_{today}.csv"
    filepath = os.path.join(output_dir, filename)

    with open(filepath, "w", newline="") as file:
        writer = csv.writer(file)

        writer.writerow([
            "station_id",
            "fuel_type",
            "liters_sold",
            "sale_time"
        ])

        writer.writerow([
            station_id,
            "AI-95",
            1200,
            datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ])

    print(f"Created: {filename}")
