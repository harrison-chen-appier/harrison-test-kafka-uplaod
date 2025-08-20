import json
import uuid
import os
import argparse
import tempfile
from google.cloud import storage

def random_cookie():
    return uuid.uuid4().hex

def random_idfa():
    return str(uuid.uuid4()).upper()

def base_common(index, appier_id, cookie, idfa, timestamp_base):
    return {
        ".hops": [],
        ".received.local": timestamp_base + 270,
        ".trigger": True,
        "app": "aiqua",
        "appier_app_id": "58caacd22d4bd50ef30d",
        "appier_device_id": f"aq:58caacd22d4bd50ef30d:ios:{appier_id}",
        "appier_device_id_v2": f"aq:58caacd22d4bd50ef30d:ios:{appier_id}",
        "partition_key": f"appier_device_id:aq:58caacd22d4bd50ef30d:ios:{appier_id}",
        "source_id": "aq:58caacd22d4bd50ef30d:ios",
        "bucket": "",
        "ce": {},
        "close": True,
        "co": {},
        "context": {},
        "cookie": cookie,
        "cs": {},
        "debug": "",
        "euid": uuid.uuid4().hex[:12],
        "event": "",
        "excluded": False,
        "func": "identify",
        "hops": [],
        "httpref": "",
        "https": "0",
        "instance": "woopra",
        "ip": "123.193.193.170",
        "object": "",
        "org": "",
        "passive": "0",
        "platform": "ios",
        "producer": "qgraph-device-backend",
        "project": "aiquasdk.prd.com",
        "project_id": 380277,
        "random-cookie": "0",
        "received": timestamp_base + 195,
        "response": "",
        "salt": "Q6Of",
        "src": "91.134.9.62",
        "timeout": 30000,
        "timestamp": timestamp_base,
        "trigger": False,
        "ua": "Java/17.0.6",
        "visit": {
            "browser": "Unknown",
            "city": "Taipei",
            "cont": "AS",
            "country": "TW",
            "device": "mobile",
            "lang": "Unknown",
            "os": "Unknown",
            "region": "Taipei City",
            "screen": "",
            "timezone": "Asia/Taipei"
        }
    }

def upload_to_gcs(bucket_name, source_file_path, destination_blob_name):
    """Upload a file to Google Cloud Storage"""
    try:
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(destination_blob_name)

        blob.upload_from_filename(source_file_path)
        print(f"Uploaded {source_file_path} to gs://{bucket_name}/{destination_blob_name}")
        return True
    except Exception as e:
        print(f"Error uploading to GCS: {e}")
        return False

def generate_round_data(round_num, appier_id_start, line_per_file, timestamp_base, businessunit="inBatches", gcs_bucket=None, gcs_prefix="", keep_local=False):
    """Generate data for one round (8 different patterns)"""

    # Create output directory if it doesn't exist
    os.makedirs("generated_files", exist_ok=True)

    for round_index in range(8):  # 8 rounds per loop
        file_num = round_num * 8 + round_index + 1
        filename = f"generated_files/file_{file_num:05d}.json"

        with open(filename, "w") as f:
            for i in range(line_per_file):
                appier_id = str(appier_id_start + i)
                idfa = random_idfa()
                cookie = random_cookie()
                timestamp = timestamp_base + i * 1000

                # Base common data
                common = base_common(i, appier_id, cookie, idfa, timestamp)

                # Generate different patterns based on round_index
                if round_index == 0:  # 1st round - like first line of template
                    cv = {
                        "special_key": f"xxx_har_gen_{line_per_file}",
                        "age": 20,
                        "app_version": "7.32.3",
                        "appier_id": appier_id,
                        "appier_id_ios": appier_id,
                        "device_brand": "Apple",
                        "device_manufacturer": "Apple",
                        "device_model": "iPhone 11 Pro",
                        "device_os_version": "18.5",
                        "idfa": idfa,
                        "idfv": str(uuid.uuid4()).upper(),
                        "sdk_sub_type": "ios",
                        "sdk_sub_version": "8.2.0",
                        "sdk_version": "8.2.0"
                    }
                    data = {**common, "cv": cv, ".pid": f"appier_id;{appier_id}"}
                    f.write(json.dumps(data) + "\n")

                elif round_index in [1, 3, 5, 7]:  # Rounds 1, 3, 5, 7 - use 5th line template
                    # Use 5th line template (page_viewed event with ce data)
                    # Use same appier_id for all 5000 events in this round
                    for j in range(2500):
                        data = {
                            **common,
                            "func": "ce",
                            "event": "page_viewed",
                            "platform": "ios",
                            "src": "91.134.9.69",
                            "ip": "36.229.92.51",
                            "cv": {
                                "idfa": random_idfa(),
                                "appier_id": appier_id,
                                "appier_id_ios": appier_id
                            },
                            ".pid": f"appier_id;{appier_id}",  # Updated to use appier_id format
                            "ce": {
                                "businessunit": businessunit,
                                "cid_last_viewed": "2445059",
                                "referrer": "https://shop.pxgo.com.tw/mweb/#/home-activity-index?customParams={%22activityId%22:%221436%22}",
                                "url": f"https://shop.pxgo.com.tw/mweb/{appier_id}/#/",
                                "uuid": str(uuid.uuid4())
                            },
                            "visit": {
                                "browser": "Unknown",
                                "city": "New Taipei City",
                                "cont": "AS",
                                "country": "TW",
                                "device": "mobile",
                                "lang": "Unknown",
                                "os": "Unknown",
                                "referrerquery": "",
                                "referrertype": "direct",
                                "referrerurl": "",
                                "region": "New Taipei City",
                                "screen": "",
                                "timezone": "Asia/Taipei"
                            }
                        }
                        f.write(json.dumps(data) + "\n")

                elif round_index == 2:  # 3rd round - with phone_no
                    phone_no = f"0102{appier_id}"
                    cv = {
                        "special_key": f"xxx_har_gen_{line_per_file}",
                        "age": 30,
                        "phone_no": phone_no,
                        "app_version": "7.32.3",
                        "appier_id": appier_id,
                        "appier_id_ios": appier_id,
                        "device_brand": "Apple",
                        "device_manufacturer": "Apple",
                        "device_model": "iPhone 11 Pro",
                        "device_os_version": "18.5",
                        "idfa": idfa,
                        "idfv": str(uuid.uuid4()).upper(),
                        "sdk_sub_type": "ios",
                        "sdk_sub_version": "8.2.0",
                        "sdk_version": "8.2.0"
                    }
                    data = {**common, "cv": cv, "pid": f"phone_no;{phone_no}"}
                    f.write(json.dumps(data) + "\n")

                elif round_index == 4:  # 5th round - with email
                    phone_no = f"0102{appier_id}"
                    email = f"maaaaaa_{appier_id}@test.com.tw"
                    cv = {
                        "special_key": f"xxx_har_gen_{line_per_file}",
                        "age": 40,
                        "phone_no": phone_no,
                        "email": email,
                        "app_version": "7.32.3",
                        "appier_id": appier_id,
                        "appier_id_ios": appier_id,
                        "device_brand": "Apple",
                        "device_manufacturer": "Apple",
                        "device_model": "iPhone 11 Pro",
                        "device_os_version": "18.5",
                        "idfa": idfa,
                        "idfv": str(uuid.uuid4()).upper(),
                        "sdk_sub_type": "ios",
                        "sdk_sub_version": "8.2.0",
                        "sdk_version": "8.2.0"
                    }
                    data = {**common, "cv": cv, "pid": f"email;{email}"}
                    f.write(json.dumps(data) + "\n")

                elif round_index == 6:  # 7th round - with user_id
                    phone_no = f"0102{appier_id}"
                    email = f"maaaaaa_{appier_id}@test.com.tw"
                    user_id = f"mxxx_{appier_id}"
                    cv = {
                        "special_key": f"xxx_har_gen_{line_per_file}",
                        "age": 50,
                        "phone_no": phone_no,
                        "email": email,
                        "user_id": user_id,
                        "app_version": "7.32.3",
                        "appier_id": appier_id,
                        "appier_id_ios": appier_id,
                        "device_brand": "Apple",
                        "device_manufacturer": "Apple",
                        "device_model": "iPhone 11 Pro",
                        "device_os_version": "18.5",
                        "idfa": idfa,
                        "idfv": str(uuid.uuid4()).upper(),
                        "sdk_sub_type": "ios",
                        "sdk_sub_version": "8.2.0",
                        "sdk_version": "8.2.0"
                    }
                    data = {**common, "cv": cv, "pid": f"user_id;{user_id}"}
                    f.write(json.dumps(data) + "\n")

        print(f"Generated file {filename} (round {round_index + 1}/8) with {line_per_file} lines")
        print(f"  Appier_id range: {appier_id_start} - {appier_id_start + line_per_file - 1}")
        print(f"  Special_key: xxx_har_gen_{line_per_file}")

        # Upload to GCS if bucket is specified
        if gcs_bucket:
            gcs_blob_name = f"{gcs_prefix}file_{file_num:05d}.json"
            upload_success = upload_to_gcs(gcs_bucket, filename, gcs_blob_name)
            if upload_success and not keep_local:
                # Remove local file after successful upload unless --keep-local is specified
                os.remove(filename)
                print(f"Removed local file {filename} after successful GCS upload")

def main():
    parser = argparse.ArgumentParser(description="Generate data files with configurable parameters")
    parser.add_argument("--line_per_file", type=int, default=1000, help="Number of lines per file")
    parser.add_argument("--started_id", type=int, default=200000001, help="Starting appier_id")
    parser.add_argument("--total_loops", type=int, default=450, help="Total number of loops (450 = 3600 files)")
    parser.add_argument("--gcs-bucket", type=str, help="GCS bucket name for direct upload")
    parser.add_argument("--gcs-prefix", type=str, default="", help="GCS blob prefix (e.g., 'data/2024/')")
    parser.add_argument("--keep-local", action="store_true", help="Keep local files after GCS upload")
    parser.add_argument("--businessunit", type=str, default="inBatches", help="Business unit value for CE events")

    args = parser.parse_args()

    print(f"Generating {args.total_loops} loops with {args.line_per_file} lines per file")
    print(f"Starting appier_id: {args.started_id}")
    print(f"Total files to generate: {args.total_loops * 8}")
    print(f"Business unit: {args.businessunit}")
    if args.gcs_bucket:
        print(f"GCS Upload: gs://{args.gcs_bucket}/{args.gcs_prefix}")
        print(f"Keep local files: {args.keep_local}")
    print("=" * 60)

    timestamp_base = int(time.time() * 1000)

    for loop_num in range(args.total_loops):
        appier_id_start = args.started_id + (loop_num * args.line_per_file)
        generate_round_data(loop_num, appier_id_start, args.line_per_file, timestamp_base,
                          args.businessunit, args.gcs_bucket, args.gcs_prefix, args.keep_local)

        # Progress indicator
        if (loop_num + 1) % 50 == 0:
            print(f"Progress: {loop_num + 1}/{args.total_loops} loops completed")

    print("=" * 60)
    print(f"Successfully generated {args.total_loops * 8} files")
    print(f"Each file contains {args.line_per_file} lines of data")

if __name__ == "__main__":
    import time
    main()