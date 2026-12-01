import time
import psycopg2
from pymongo import MongoClient, ASCENDING, UpdateOne
from pymongo.errors import PyMongoError

# --- 1. Configuration ---
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB_NAME = "eidsn_operational"              # Target MongoDB database
GENERATION_COLLECTION = "generation_test_ba_move"  # Generation collection
SIT_COLLECTION = "SITcalculations_test"          # SIT calculations collection
GENERATORS_COLLECTION = "Generators"             # Generator metadata collection

BATCH_SIZE = 100                                 # 100 docs per batch
TEMP_GEN_INDEX = "idx_gen_BA_temp"
TEMP_SIT_INDEX = "idx_sitCalcs_BA_temp"

# Constants from SIT.py / Parameters collection (Verify exact values)
CONTINGENCY = 2750.0
UFLS = 59.5
QUALITY_LIMIT = 100

PG_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "your_postgres_db",
    "user": "your_username",
    "password": "your_password",
}


# --- 2. PostgreSQL Update ---
def update_postgres():
    """Removes CPLE/CPLW from public.bas and reassigns their generators to DUK."""
    print("--- Step 1: Updating PostgreSQL ---")
    conn = psycopg2.connect(**PG_CONFIG)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM public.bas WHERE rc = 'VACAR' AND name IN ('CPLE', 'CPLW');")
                print(f"Deleted {cur.rowcount} rows from public.bas.")
                cur.execute("UPDATE public.generators SET ba = 'DUK' WHERE rc = 'VACAR' AND ba IN ('CPLE', 'CPLW');")
                print(f"Updated {cur.rowcount} rows in public.generators.\n")
    finally:
        conn.close()


# --- 3. MongoDB Generators Metadata Update & Load ---
def update_and_load_mongo_generators(db):
    """Updates BA to DUK in MongoDB Generators collection and builds the 'areas' lookup."""
    print(f"--- Step 2: Updating & Loading '{GENERATORS_COLLECTION}' ---")
    gen_meta_col = db[GENERATORS_COLLECTION]

    res = gen_meta_col.update_many(
        {"rc": "VACAR", "ba": {"$in": ["CPLE", "CPLW"]}},
        {"$set": {"ba": "DUK"}},
    )
    print(f"Modified {res.modified_count} documents in '{GENERATORS_COLLECTION}'.")

    areas = {}
    projection = {"_id": 0, "inertia": 1, "rc": 1, "ba": 1, "mvaBase": 1, "iccpId": 1, "psseBusName": 1, "machineId": 1}
    for item in gen_meta_col.find({}, projection):
        iccp_id = item.get("iccpId")
        if iccp_id:
            areas[iccp_id] = {
                "Inertia": item.get("inertia", 0.0),
                "RC": item.get("rc"),
                "BA": item.get("ba"),
                "MVABase": item.get("mvaBase", 0.0),
                "psseBusName": item.get("psseBusName"),
                "machineId": item.get("machineId"),
            }

    print(f"Loaded {len(areas)} generator entries into 'areas' lookup.\n")
    return areas


# --- 4. Batch Update for Generation Collection ---
def batch_update_generation_collection(db):
    """Updates BA -> DUK and unsets old badatalinkstatus keys in batches."""
    print(f"--- Step 3: Batch Updating '{GENERATION_COLLECTION}' ---")
    col = db[GENERATION_COLLECTION]

    query = {
        "$or": [
            {"payload.measurements.BA": {"$in": ["CPLE", "CPLW"]}},
            {"payload.badatalinkstatus.VACAR|CPLE,Minneapolis": {"$exists": True}},
            {"payload.badatalinkstatus.VACAR|CPLE,Bloomington": {"$exists": True}},
            {"payload.badatalinkstatus.VACAR|CPLW,Minneapolis": {"$exists": True}},
            {"payload.badatalinkstatus.VACAR|CPLW,Bloomington": {"$exists": True}},
        ]
    }
    update_op = {
        "$set": {"payload.measurements.$[elem].BA": "DUK"},
        "$unset": {
            "payload.badatalinkstatus.VACAR|CPLE,Minneapolis": "",
            "payload.badatalinkstatus.VACAR|CPLE,Bloomington": "",
            "payload.badatalinkstatus.VACAR|CPLW,Minneapolis": "",
            "payload.badatalinkstatus.VACAR|CPLW,Bloomington": "",
        },
    }
    array_filters = [{"elem.BA": {"$in": ["CPLE", "CPLW"]}}]

    total_to_process = col.count_documents(query)
    print(f"Found {total_to_process} matching documents in '{GENERATION_COLLECTION}'.")
    if total_to_process == 0:
        print("Nothing to update in generation collection.\n")
        return

    total_modified = 0
    batch_number = 0
    start_time = time.time()

    try:
        col.create_index([("payload.measurements.BA", ASCENDING)], name=TEMP_GEN_INDEX)
        while True:
            batch_ids = [doc["_id"] for doc in col.find(query, {"_id": 1}).limit(BATCH_SIZE)]
            if not batch_ids:
                break

            batch_number += 1
            res = col.update_many({"_id": {"$in": batch_ids}}, update_op, array_filters=array_filters)
            total_modified += res.modified_count
            print(f"[Generation] Batch {batch_number} | Modified: {res.modified_count} | Total: {total_modified}/{total_to_process} | Time: {round(time.time() - start_time, 2)}s")
    finally:
        if TEMP_GEN_INDEX in col.index_information():
            col.drop_index(TEMP_GEN_INDEX)
        print(f"Step 3 Complete -> Total Generation Docs Modified: {total_modified}\n")

# --- 5. SIT.py Calculation Logic for VACAR|DUK ---
def compute_duk_from_generation(gen_payload, areas):
    """Recalculates VACAR|DUK metrics from updated generation measurements & badatalinkstatus."""
    measurements = gen_payload.get("measurements", [])
    statuses = gen_payload.get("badatalinkstatus", {})

    mva_total = 0.0
    sir_total = 0.0
    duk_measurements = []

    for m in measurements:
        if m.get("RC") != "VACAR" or m.get("BA") != "DUK":
            continue

        gen_id = m.get("ID")
        if gen_id not in areas:
            continue

        mw = m.get("value", 0.0)
        mw1 = mw
        mvabase_gen = areas[gen_id]["MVABase"]
        mvabase = mvabase_gen

        if mw < 0.5:
            mw, mw1, mvabase = 0, 0, 0

        quality = m.get("Q", 0)
        if quality >= QUALITY_LIMIT and quality < 128:
            mw1, mvabase = 0, 0

        inertia = areas[gen_id]["Inertia"]
        si_base = float(mvabase) * float(inertia) if mw1 is not None else 0

        mva_total += mvabase
        sir_total += si_base
        duk_measurements.append({
            "id": gen_id,
            "value": mw,
            "quality": quality,
            "psseBusName": areas[gen_id]["psseBusName"],
            "machineId": areas[gen_id]["machineId"],
            "mva": mvabase_gen,
            "inertia": inertia,
        })

    rocof_total = 0 if sir_total == 0.0 else (CONTINGENCY / (2.0 * sir_total)) * 60.0
    time_to_ufls = round((60.0 - UFLS) / rocof_total, 4) if rocof_total != 0 else 0
    ei_inertia = round(sir_total / mva_total, 3) if mva_total != 0 else 0.0

    try:
        percent_g = max(statuses["VACAR|DUK,Minneapolis"]["percentG"], statuses["VACAR|DUK,Bloomington"]["percentG"])
    except Exception:
        percent_g = 0

    return {
        "BA": "DUK",
        "RC": "VACAR",
        "Type": 0,
        "MVA": round(mva_total, 3),
        "SIR": round(sir_total, 3),
        "ROCOF": round(rocof_total, 2),
        "FreqDev": round(rocof_total / 2, 3),
        "TimeToUFLS": time_to_ufls,
        "EIInertiaConstant": ei_inertia,
        "percentG": percent_g,
        "Measurements": duk_measurements,
    }


# --- 6. Batch Update for SITcalculations Collection ---
def batch_recalculate_sit_collection(db, areas):
    """Recalculates VACAR|DUK in SITcalculations in batches via linked header.snapshotID."""
    print(f"--- Step 4: Batch Updating '{SIT_COLLECTION}' ---")
    sit_col = db[SIT_COLLECTION]
    gen_col = db[GENERATION_COLLECTION]

    sit_query = {"payload.sitCalcs.BA": {"$in": ["CPLE", "CPLW"]}}
    total_to_process = sit_col.count_documents(sit_query)
    print(f"Found {total_to_process} matching documents in '{SIT_COLLECTION}'.")
    if total_to_process == 0:
        print("Nothing to update in SITcalculations collection.\n")
        return

    total_modified = 0
    batch_number = 0
    last_id = None
    start_time = time.time()

    try:
        sit_col.create_index([("payload.sitCalcs.BA", ASCENDING)], name=TEMP_SIT_INDEX)
        gen_col.create_index([("header.snapshotID", ASCENDING)], background=True)

        while True:
            batch_query = dict(sit_query)
            if last_id is not None:
                batch_query["_id"] = {"$gt": last_id}

            sit_docs = list(sit_col.find(batch_query).sort("_id", ASCENDING).limit(BATCH_SIZE))
            if not sit_docs:
                break

            batch_number += 1
            last_id = sit_docs[-1]["_id"]

            snapshot_ids = [d.get("header", {}).get("snapshotID") for d in sit_docs if d.get("header", {}).get("snapshotID")]
            gen_map = {
                g["header"]["snapshotID"]: g.get("payload", {})
                for g in gen_col.find(
                    {"header.snapshotID": {"$in": snapshot_ids}},
                    {"header.snapshotID": 1, "payload.measurements": 1, "payload.badatalinkstatus": 1},
                )
            }

            bulk_ops = []
            for doc in sit_docs:
                snap_id = doc.get("header", {}).get("snapshotID")
                gen_payload = gen_map.get(snap_id)
                if not gen_payload:
                    continue

                new_duk_calc = compute_duk_from_generation(gen_payload, areas)

                updated_calcs = [
                    c for c in doc.get("payload", {}).get("sitCalcs", [])
                    if c.get("BA") not in ("CPLE", "CPLW")
                    and not (c.get("BA") == "DUK" and c.get("RC") == "VACAR")
                ]
                updated_calcs.append(new_duk_calc)
                bulk_ops.append(UpdateOne({"_id": doc["_id"]}, {"$set": {"payload.sitCalcs": updated_calcs}}))

            batch_modified = 0
            if bulk_ops:
                res = sit_col.bulk_write(bulk_ops)
                batch_modified = res.modified_count
                total_modified += batch_modified

            print(f"[SITcalcs] Batch {batch_number} | Modified: {batch_modified} | Total: {total_modified}/{total_to_process} | Time: {round(time.time() - start_time, 2)}s")
    finally:
        if TEMP_SIT_INDEX in sit_col.index_information():
            sit_col.drop_index(TEMP_SIT_INDEX)
        print(f"Step 4 Complete -> Total SIT Docs Modified: {total_modified}\n")


# --- 7. Main Entry Point ---
def main():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=30000, socketTimeoutMS=None)
    try:
        update_postgres()
        db = client[MONGO_DB_NAME]
        areas = update_and_load_mongo_generators(db)
        batch_update_generation_collection(db)
        batch_recalculate_sit_collection(db, areas)
        print("All PostgreSQL and MongoDB batch migration steps completed successfully.")
    except (PyMongoError, psycopg2.Error) as err:
        print(f"Database error: {err}")
    finally:
        client.close()


if __name__ == "__main__":
    main()
    
