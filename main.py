from datetime import datetime, timedelta, time
from typing import Dict, List, Tuple
from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.responses import FileResponse
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Time
from sqlalchemy.orm import sessionmaker, declarative_base
from sqlalchemy.sql import func
import pytz
import pandas as pd
import zipfile
import csv
import uuid
import os

# --- Database setup ---
Base = declarative_base()
DB_PATH = "sqlite:///store_monitoring.db"
engine = create_engine(DB_PATH, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(bind=engine)

class StoreStatus(Base):
    __tablename__ = "store_status"
    id = Column(Integer, primary_key=True, autoincrement=True)
    store_id = Column(String, index=True)
    timestamp_utc = Column(DateTime, index=True)
    status = Column(String)  # "active" or "inactive"

class BusinessHours(Base):
    __tablename__ = "business_hours"
    id = Column(Integer, primary_key=True, autoincrement=True)
    store_id = Column(String, index=True)
    day_of_week = Column(Integer)  # 0=Monday, 6=Sunday
    start_time_local = Column(Time)
    end_time_local = Column(Time)

class StoreTimezone(Base):
    __tablename__ = "store_timezone"
    id = Column(Integer, primary_key=True, autoincrement=True)
    store_id = Column(String, index=True)
    timezone_str = Column(String)

class ReportStatus(Base):
    __tablename__ = "report_status"
    report_id = Column(String, primary_key=True)
    status = Column(String)  # "Running" or "Complete" or "Failed"
    csv_path = Column(String, nullable=True)

Base.metadata.create_all(bind=engine)

# --- FastAPI setup ---
app = FastAPI()

# --- Helper functions ---
def load_csvs_to_db():
    print("Checking if DB needs loading...", flush=True)
    session = SessionLocal()
    try:
        if not os.path.exists("store-monitoring-data.zip"):
            print("Zip file not found!", flush=True)
            session.close()
            return

        # Detect current table states
        has_status = session.query(StoreStatus.id).first() is not None
        has_hours = session.query(BusinessHours.id).first() is not None
        has_tz = session.query(StoreTimezone.id).first() is not None

        if has_status and has_hours and has_tz:
            print("DB already loaded.", flush=True)
            session.close()
            return

        print("Opening local zip file...", flush=True)
        with zipfile.ZipFile("store-monitoring-data.zip", "r") as z:

            # Store status
            if not has_status:
                print("Loading store_status.csv (first 10000 rows only)...", flush=True)
                sfn = next((name for name in z.namelist() if name.lower().endswith("store_status.csv")), None)
                if not sfn:
                    print("store_status.csv missing from archive.", flush=True)
                else:
                    with z.open(sfn) as f:
                        df = pd.read_csv(f, nrows=10000)
                        store_status_objs = []
                        for _, row in df.iterrows():
                            try:
                                ts_utc = pd.to_datetime(str(row["timestamp_utc"]), utc=True)
                                ts_utc_naive = ts_utc.tz_convert("UTC").tz_localize(None).to_pydatetime()
                                store_status_objs.append(
                                    StoreStatus(
                                        store_id=str(row["store_id"]),
                                        timestamp_utc=ts_utc_naive,
                                        status=row["status"],
                                    )
                                )
                            except Exception as ts_err:
                                print(f"Parse error in store_status.csv row: {row} -- {ts_err}", flush=True)
                        if store_status_objs:
                            session.bulk_save_objects(store_status_objs)
                            print(f"Inserted {len(store_status_objs)} store_status rows.", flush=True)

            # Menu/Business hours
            if not has_hours:
                print("Loading menu_hours.csv (first 10000 rows only)...", flush=True)
                mfn = next((name for name in z.namelist() if name.lower().endswith("menu_hours.csv")), None)
                if not mfn:
                    print("menu_hours.csv missing from archive.", flush=True)
                else:
                    with z.open(mfn) as f:
                        df = pd.read_csv(f, nrows=10000)
                        business_hours_objs = []
                        for _, row in df.iterrows():
                            try:
                                start_time = datetime.strptime(str(row["start_time_local"]), "%H:%M:%S").time()
                                end_time = datetime.strptime(str(row["end_time_local"]), "%H:%M:%S").time()
                                business_hours_objs.append(
                                    BusinessHours(
                                        store_id=str(row["store_id"]),
                                        day_of_week=int(row["dayOfWeek"]),
                                        start_time_local=start_time,
                                        end_time_local=end_time,
                                    )
                                )
                            except Exception as t_err:
                                print(f"Parse error in menu_hours.csv row: {row} -- {t_err}", flush=True)
                        if business_hours_objs:
                            session.bulk_save_objects(business_hours_objs)
                            print(f"Inserted {len(business_hours_objs)} business_hours rows.", flush=True)

            # Timezones (robust)
            if not has_tz:
                print("Looking for timezones.csv in zip...", flush=True)
                tfn = next((name for name in z.namelist() if name.lower().endswith("timezones.csv")), None)
                if tfn:
                    try:
                        with z.open(tfn) as f:
                            df = pd.read_csv(f, nrows=10000)
                            store_timezone_objs = []
                            for _, row in df.iterrows():
                                try:
                                    store_timezone_objs.append(
                                        StoreTimezone(
                                            store_id=str(row["store_id"]),
                                            timezone_str=str(row["timezone_str"]),
                                        )
                                    )
                                except Exception as tz_row_err:
                                    print(f"Row error in timezones.csv: {row} -- {tz_row_err}", flush=True)
                            if store_timezone_objs:
                                session.bulk_save_objects(store_timezone_objs)
                                print(f"Inserted {len(store_timezone_objs)} store_timezone rows.", flush=True)
                    except Exception as tzerr:
                        print(f"Error loading timezones.csv: {tzerr}", flush=True)
                else:
                    print("timezones.csv not found in archive. Skipping timezone loading.", flush=True)

            print("Committing to DB...", flush=True)
            session.commit()
            print("DB load complete.", flush=True)
    except Exception as e:
        print(f"Error during DB load: {e}", flush=True)
    finally:
        session.close()

def get_max_timestamp() -> datetime:
    session = SessionLocal()
    try:
        max_ts = session.query(func.max(StoreStatus.timestamp_utc)).scalar()
        return max_ts
    finally:
        session.close()

def get_store_ids() -> List[str]:
    session = SessionLocal()
    try:
        ids = [row[0] for row in session.query(StoreStatus.store_id).distinct()]
        print("Store IDs found:", ids, flush=True)
        return ids
    finally:
        session.close()

def get_timezone(store_id: str) -> str:
    session = SessionLocal()
    try:
        tz = session.query(StoreTimezone.timezone_str).filter_by(store_id=store_id).scalar()
        return tz or "America/Chicago"
    finally:
        session.close()

def get_business_hours(store_id: str) -> Dict[int, Tuple[time, time]]:
    session = SessionLocal()
    try:
        rows = session.query(BusinessHours).filter_by(store_id=store_id).all()
        if not rows:
            # 24x7
            return {i: (time(0,0,0), time(23,59,59)) for i in range(7)}
        return {row.day_of_week: (row.start_time_local, row.end_time_local) for row in rows}
    finally:
        session.close()

def get_status_observations(store_id: str, start_utc: datetime, end_utc: datetime) -> List[Tuple[datetime, str]]:
    session = SessionLocal()
    try:
        rows = session.query(StoreStatus.timestamp_utc, StoreStatus.status)\
            .filter(StoreStatus.store_id==store_id)\
            .filter(StoreStatus.timestamp_utc >= start_utc)\
            .filter(StoreStatus.timestamp_utc <= end_utc)\
            .order_by(StoreStatus.timestamp_utc).all()
        return [(row[0], row[1]) for row in rows]
    finally:
        session.close()

def get_last_status_before(store_id: str, ts: datetime) -> str:
    session = SessionLocal()
    try:
        status_value = session.query(StoreStatus.status).filter(
            StoreStatus.store_id==store_id,
            StoreStatus.timestamp_utc < ts
        ).order_by(StoreStatus.timestamp_utc.desc()).scalar()
        return status_value or "inactive"
    finally:
        session.close()

def interpolate_uptime(store_id: str, business_hours: Dict[int, Tuple[time, time]], tz_str: str, period_start: datetime, period_end: datetime) -> Tuple[float, float]:
    tz = pytz.timezone(tz_str)
    total_uptime = 0.0  # in minutes
    total_downtime = 0.0  # in minutes
    current = period_start
    while current < period_end:
        local_dt = current.astimezone(tz)
        dow = local_dt.weekday()
        if dow in business_hours:
            start_local, end_local = business_hours[dow]
            bh_start_local = local_dt.replace(hour=start_local.hour, minute=start_local.minute, second=start_local.second, microsecond=0)
            bh_end_local = local_dt.replace(hour=end_local.hour, minute=end_local.minute, second=end_local.second, microsecond=0)
            if bh_end_local <= bh_start_local:
                bh_end_local += timedelta(days=1)
            bh_start_utc = bh_start_local.astimezone(pytz.utc)
            bh_end_utc = bh_end_local.astimezone(pytz.utc)
            interval_start = max(bh_start_utc, period_start)
            interval_end = min(bh_end_utc, period_end)
            if interval_start >= interval_end:
                current += timedelta(days=1)
                continue
            # Build event timeline with status at start, observation changes, and end
            obs = get_status_observations(store_id, interval_start, interval_end)
            start_status = get_last_status_before(store_id, interval_start)
            events: List[Tuple[datetime, str]] = [(interval_start, start_status)]
            events.extend(obs)
            if not events or events[-1][0] != interval_end:
                # Carry forward last known status to interval end
                last_status = events[-1][1] if events else start_status
                events.append((interval_end, last_status))
            for i in range(len(events) - 1):
                start_t, status = events[i]
                end_t = events[i + 1][0]
                delta = (end_t - start_t).total_seconds() / 60.0
                if status == "active":
                    total_uptime += delta
                else:
                    total_downtime += delta
        current = (local_dt + timedelta(days=1)).astimezone(pytz.utc)
    return total_uptime, total_downtime

def generate_report(report_id: str):
    print("BEGIN generate_report for", report_id, flush=True)
    try:
        max_ts = get_max_timestamp()
        print("max_ts:", max_ts, flush=True)
        if not max_ts:
            print("No store_status data loaded!", flush=True)
            raise Exception("No store status data found in DB")
        store_ids = get_store_ids()
        print("store_ids:", store_ids, flush=True)
        if not store_ids:
            print("No store_ids found, aborting report.", flush=True)
            raise Exception("No stores in DB!")
        rows = []
        for store_id in store_ids:
            try:
                tz_str = get_timezone(store_id)
                business_hours = get_business_hours(store_id)
                period_end = max_ts
                period_start = max_ts - timedelta(hours=1)
                uptime_min, downtime_min = interpolate_uptime(store_id, business_hours, tz_str, period_start, period_end)
                period_start_day = max_ts - timedelta(days=1)
                uptime_day, downtime_day = interpolate_uptime(store_id, business_hours, tz_str, period_start_day, period_end)
                period_start_week = max_ts - timedelta(days=7)
                uptime_week, downtime_week = interpolate_uptime(store_id, business_hours, tz_str, period_start_week, period_end)
                rows.append([
                    store_id,
                    round(uptime_min, 2),
                    round(uptime_day/60.0, 2),
                    round(uptime_week/60.0, 2),
                    round(downtime_min, 2),
                    round(downtime_day/60.0, 2),
                    round(downtime_week/60.0, 2)
                ])
            except Exception as suberr:
                print(f"Error processing store_id={store_id}: {suberr}", flush=True)
        csv_path = f"report_{report_id}.csv"
        print("Writing CSV to", csv_path, flush=True)
        with open(csv_path, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow([
                "store_id",
                "uptime_last_hour(in minutes)",
                "uptime_last_day(in hours)",
                "uptime_last_week(in hours)",
                "downtime_last_hour(in minutes)",
                "downtime_last_day(in hours)",
                "downtime_last_week(in hours)"
            ])
            writer.writerows(rows)
        print("CSV written successfully.", flush=True)
        # Update report status in DB only after file exists
        session = SessionLocal()
        report = session.query(ReportStatus).filter_by(report_id=report_id).first()
        if report:
            report.status = "Complete"
            report.csv_path = csv_path
            session.commit()
            print(f"Report {report_id} marked Complete.", flush=True)
        session.close()
    except Exception as e:
        print(f"Error in generate_report: {e}", flush=True)
        session = SessionLocal()
        report = session.query(ReportStatus).filter_by(report_id=report_id).first()
        if report:
            report.status = "Failed"
            session.commit()
            print(f"Report {report_id} marked Failed.", flush=True)
        session.close()

# --- API endpoints ---
@app.on_event("startup")
def startup_event():
    load_csvs_to_db()

@app.post("/trigger_report")
def trigger_report(background_tasks: BackgroundTasks):
    report_id = str(uuid.uuid4())
    session = SessionLocal()
    session.add(ReportStatus(report_id=report_id, status="Running"))
    session.commit()
    session.close()
    print(f"Triggered report {report_id}", flush=True)
    background_tasks.add_task(generate_report, report_id)
    return {"report_id": report_id}

@app.get("/get_report")
def get_report(report_id: str):
    session = SessionLocal()
    report = session.query(ReportStatus).filter_by(report_id=report_id).first()
    session.close()
    if not report:
        raise HTTPException(status_code=404, detail="Report not found")
    if report.status == "Running":
        return {"status": "Running"}
    elif report.status == "Failed":
        return {"status": "Failed", "error": "Report generation failed, check server logs."}
    elif report.status == "Complete":
        if not os.path.exists(report.csv_path):
            raise HTTPException(status_code=500, detail="CSV file missing, but marked complete")
        return FileResponse(report.csv_path, media_type="text/csv", filename="report.csv")
    else:
        raise HTTPException(status_code=500, detail="Unknown report status")
