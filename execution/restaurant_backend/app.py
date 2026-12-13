"""
FastAPI Backend for Restaurant & Cafe Live Availability, Table Bookings,
Express Pickup Orders, and Business Owner Reservation Management Portal.
"""

from __future__ import annotations

import hmac
import os
from datetime import date as dt_date
from pathlib import Path
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from jinja2 import Environment, FileSystemLoader, select_autoescape
from pydantic import BaseModel, Field

from . import db

BASE_DIR = Path(__file__).resolve().parents[2]
load_dotenv(BASE_DIR / ".env")

TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"
DEMO_SITE_DIR = BASE_DIR / "web" / "demos" / "restaurant-cafe"
DB_PATH: Path = db.DEFAULT_DB_PATH
ADMIN_PIN: str = os.getenv("RESTAURANT_ADMIN_PIN", "4180")


def _db() -> Path:
    return DB_PATH


def require_admin(x_admin_pin: str = Header(default="")) -> None:
    expected = os.getenv("RESTAURANT_ADMIN_PIN", ADMIN_PIN)
    if not x_admin_pin or not hmac.compare_digest(x_admin_pin.strip(), expected.strip()):
        raise HTTPException(status_code=401, detail="Invalid or missing Host PIN")


class PublicReservationRequest(BaseModel):
    date: str = Field(..., min_length=10, max_length=10)
    period_key: str = Field(..., min_length=2, max_length=24)
    time_slot: str = Field(..., min_length=3, max_length=16)
    guests_count: int = Field(default=2, ge=1, le=20)
    zone: str = Field(..., min_length=2, max_length=64)
    guest_name: str = Field(..., min_length=1, max_length=120)
    guest_phone: str = Field(..., min_length=4, max_length=40)
    guest_email: str = Field(..., min_length=3, max_length=120)
    occasion: str = Field(default="Casual Dining", max_length=80)
    notes: str = Field(default="", max_length=600)
    website_confirm_hp: str = Field(default="", max_length=100)
    client_now: Optional[str] = Field(default=None, max_length=24)


class PublicOrderItem(BaseModel):
    id: str
    name: str
    price: float
    qty: int = Field(default=1, ge=1, le=50)


class PublicOrderRequest(BaseModel):
    pickup_window: str = Field(..., min_length=2, max_length=80)
    guest_name: str = Field(..., min_length=1, max_length=120)
    guest_phone: str = Field(..., min_length=4, max_length=40)
    items: List[PublicOrderItem]


class AdminReservationUpdate(BaseModel):
    status: Optional[str] = None
    date: Optional[str] = None
    time_slot: Optional[str] = None
    zone: Optional[str] = None
    guests_count: Optional[int] = Field(default=None, ge=1, le=20)
    table_id: Optional[str] = None
    notes: Optional[str] = None


class AdminPeriodUpdate(BaseModel):
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    interval_minutes: Optional[int] = Field(default=None, ge=15, le=120)
    is_enabled: Optional[bool] = None
    closed_weekdays: Optional[List[int]] = None


class AdminTableUpdate(BaseModel):
    is_active: Optional[bool] = None
    max_guests: Optional[int] = Field(default=None, ge=1, le=20)
    label: Optional[str] = None


class AdminOverrideCreate(BaseModel):
    date: str = Field(..., min_length=10, max_length=10)
    period_key: str = Field(default="*", max_length=24)
    time_slot: str = Field(default="*", max_length=16)
    zone: str = Field(default="*", max_length=64)
    is_closed: bool = True
    note: str = Field(default="", max_length=160)


class AdminOrderUpdate(BaseModel):
    status: str


class AdminTableCreate(BaseModel):
    table_id: str = Field(..., min_length=1, max_length=12)
    label: str = Field(..., min_length=1, max_length=60)
    zone: str = Field(..., min_length=2, max_length=64)
    min_guests: int = Field(default=1, ge=1, le=20)
    max_guests: int = Field(default=4, ge=1, le=20)


class AdminZoneToggle(BaseModel):
    zone: str
    is_active: bool


class AdminVenueUpdate(BaseModel):
    venue_name: Optional[str] = None
    address: Optional[str] = None
    phone: Optional[str] = None
    email: Optional[str] = None


class AdminDailyLogSave(BaseModel):
    date: str = Field(..., min_length=10, max_length=10)


app = FastAPI(title="Sora Kitchen Reservation Backend", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def _no_store_api_headers(request: Request, call_next):
    response = await call_next(request)
    if request.url.path.startswith("/api/") or request.url.path == "/admin":
        response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        response.headers["Pragma"] = "no-cache"
    return response


@app.on_event("startup")
def _startup() -> None:
    db.init_db(_db())


@app.get("/api/health")
def api_health() -> Dict[str, Any]:
    db.init_db(_db())
    return {"status": "ok", "venue": db.get_venue_info(_db()).get("venue_name", "")}


@app.get("/api/public/availability")
def api_public_availability(
    date: str = Query(default_factory=lambda: dt_date.today().isoformat()),
    guests: int = Query(default=2, ge=1, le=20),
    client_now: Optional[str] = None,
) -> Dict[str, Any]:
    try:
        return db.get_availability(date, guests, db_path=_db(), client_now=client_now)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/public/reservations")
def api_public_create_reservation(req: PublicReservationRequest) -> Dict[str, Any]:
    if req.website_confirm_hp.strip():
        raise HTTPException(status_code=400, detail="Rejected submission")
    try:
        res = db.create_reservation(
            date_str=req.date,
            period_key=req.period_key,
            time_slot=req.time_slot,
            guests_count=req.guests_count,
            zone=req.zone,
            guest_name=req.guest_name,
            guest_phone=req.guest_phone,
            guest_email=req.guest_email,
            occasion=req.occasion,
            notes=req.notes,
            client_now=req.client_now,
            db_path=_db(),
        )
        return {"reservation": res}
    except LookupError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/public/orders")
def api_public_create_order(req: PublicOrderRequest) -> Dict[str, Any]:
    try:
        order = db.create_pickup_order(
            pickup_window=req.pickup_window,
            guest_name=req.guest_name,
            guest_phone=req.guest_phone,
            items=[i.model_dump() for i in req.items],
            db_path=_db(),
        )
        return {"order": order}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/admin", response_class=HTMLResponse)
def admin_portal() -> HTMLResponse:
    db.init_db(_db())
    env = Environment(
        loader=FileSystemLoader(str(TEMPLATES_DIR)),
        autoescape=select_autoescape(["html", "j2"]),
    )
    tpl = env.get_template("admin.html.j2")
    venue = db.get_venue_info(_db())
    return HTMLResponse(
        tpl.render(
            venue_name=venue.get("venue_name", "Host Portal"),
            today_iso=dt_date.today().isoformat(),
        )
    )


@app.get("/api/admin/overview")
def api_admin_overview(
    date: str = Query(default_factory=lambda: dt_date.today().isoformat()),
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        return db.get_admin_overview(date, db_path=_db())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/admin/daily-log")
def api_admin_get_daily_log(
    date: str = Query(default_factory=lambda: dt_date.today().isoformat()),
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        return db.get_daily_snapshot(date, db_path=_db())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/admin/daily-log")
def api_admin_save_daily_log(
    req: AdminDailyLogSave,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        return db.save_daily_snapshot(req.date, db_path=_db())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/admin/reservations")
def api_admin_create_reservation(
    req: PublicReservationRequest,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        res = db.create_reservation(
            date_str=req.date,
            period_key=req.period_key,
            time_slot=req.time_slot,
            guests_count=req.guests_count,
            zone=req.zone,
            guest_name=req.guest_name,
            guest_phone=req.guest_phone,
            guest_email=req.guest_email,
            occasion=req.occasion,
            notes=req.notes,
            db_path=_db(),
        )
        return {"reservation": res}
    except LookupError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.patch("/api/admin/reservations/{code}")
def api_admin_update_reservation(
    code: str,
    req: AdminReservationUpdate,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        res = db.update_reservation(
            code,
            status=req.status,
            date_str=req.date,
            time_slot=req.time_slot,
            zone=req.zone,
            guests_count=req.guests_count,
            table_id=req.table_id,
            notes=req.notes,
            db_path=_db(),
        )
        return {"reservation": res}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.patch("/api/admin/periods/{period_key}")
def api_admin_update_period(
    period_key: str,
    req: AdminPeriodUpdate,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        p = db.update_service_period(
            period_key,
            start_time=req.start_time,
            end_time=req.end_time,
            interval_minutes=req.interval_minutes,
            is_enabled=req.is_enabled,
            closed_weekdays=req.closed_weekdays,
            db_path=_db(),
        )
        return {"period": p}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.patch("/api/admin/tables/{table_id}")
def api_admin_update_table(
    table_id: str,
    req: AdminTableUpdate,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        tbl = db.update_table_status(
            table_id,
            is_active=req.is_active,
            max_guests=req.max_guests,
            label=req.label,
            db_path=_db(),
        )
        return {"table": tbl}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.post("/api/admin/tables")
def api_admin_create_table(
    req: AdminTableCreate,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        tbl = db.create_table(
            table_id=req.table_id,
            label=req.label,
            zone=req.zone,
            min_guests=req.min_guests,
            max_guests=req.max_guests,
            db_path=_db(),
        )
        return {"table": tbl}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/admin/zones/toggle")
def api_admin_toggle_zone(
    req: AdminZoneToggle,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    updated = db.toggle_zone_tables(req.zone, req.is_active, db_path=_db())
    return {"zone": req.zone, "is_active": req.is_active, "updated_tables": updated}


@app.patch("/api/admin/venue")
def api_admin_update_venue(
    req: AdminVenueUpdate,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    venue = db.update_venue_info(req.model_dump(exclude_none=True), db_path=_db())
    return {"venue": venue}


@app.post("/api/admin/overrides")
def api_admin_add_override(
    req: AdminOverrideCreate,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        ov = db.add_slot_override(
            date_str=req.date,
            period_key=req.period_key,
            time_slot=req.time_slot,
            zone=req.zone,
            is_closed=req.is_closed,
            note=req.note,
            db_path=_db(),
        )
        return {"override": ov}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.delete("/api/admin/overrides/{override_id}")
def api_admin_delete_override(
    override_id: int,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    ok = db.delete_slot_override(override_id, db_path=_db())
    if not ok:
        raise HTTPException(status_code=404, detail="Override not found")
    return {"deleted": override_id}


@app.patch("/api/admin/orders/{code}")
def api_admin_update_order(
    code: str,
    req: AdminOrderUpdate,
    _: None = Depends(require_admin),
) -> Dict[str, Any]:
    try:
        order = db.update_pickup_order_status(code, req.status, db_path=_db())
        return {"order": order}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


if DEMO_SITE_DIR.exists():
    app.mount("/", StaticFiles(directory=str(DEMO_SITE_DIR), html=True), name="restaurant_site")
else:
    @app.get("/")
    def api_root() -> Dict[str, Any]:
        return {
            "status": "ok",
            "service": "Sora Kitchen Reservation Backend",
            "health": "/api/health",
            "admin": "/admin",
        }
