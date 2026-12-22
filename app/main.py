from decimal import Decimal
from os import environ
from typing import Annotated, Literal

import psycopg
from fastapi import FastAPI, HTTPException, Path, Query, Request, Response
from fastapi.responses import JSONResponse
from psycopg import sql
from psycopg.rows import dict_row
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, model_validator

app = FastAPI(title="Citi Bike Training Rental", version="1.0")

PositiveId = Annotated[int, Field(gt=0, le=2**63 - 1)]
PathId = Annotated[int, Path(gt=0, le=2**63 - 1)]
Limit = Annotated[int, Query(ge=1, le=100)]
Offset = Annotated[int, Query(ge=0, le=2**31 - 1)]
Direction = Literal["asc", "desc"]
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
BikeStatus = Literal["available", "rented", "maintenance"]
Money = Annotated[Decimal, Field(ge=0, max_digits=12, decimal_places=2)]


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Customer(Input):
    email: Annotated[str, StringConstraints(
        strip_whitespace=True, to_lower=True, max_length=254,
        pattern=r"^[^\s@]+@[^\s@]+\.[^\s@]+$",
    )]
    display_name: Name | None = None
    is_active: bool = True


class Station(Input):
    name: Name
    capacity: Annotated[int, Field(gt=0, le=2**31 - 1)]
    latitude: Annotated[float, Field(ge=-90, le=90)] | None = None
    longitude: Annotated[float, Field(ge=-180, le=180)] | None = None
    is_active: bool = True

    @model_validator(mode="after")
    def coordinates_in_pairs(self):
        if (self.latitude is None) != (self.longitude is None):
            raise ValueError("Provide both latitude and longitude, or omit both")
        return self


class BicycleType(Input):
    name: Name


class Tariff(Input):
    type_id: PositiveId
    unlock_fee: Money
    price_per_minute: Money
    valid_from: AwareDatetime | None = Field(
        default=None, description="Effective time with a UTC offset. Omit for immediate use.",
    )


class RegisterBicycle(Input):
    type_id: PositiveId
    station_id: PositiveId


class Checkout(Input):
    user_id: PositiveId
    bicycle_id: PositiveId


class StationPlacement(Input):
    station_id: PositiveId


class StartRepair(Input):
    bicycle_id: PositiveId
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]


DOMAIN_ERRORS = {
    "P2001": "Customer is unavailable or already renting",
    "P2002": "Bicycle is unavailable",
    "P2003": "Station is unavailable",
    "P2004": "Station has no free space or its capacity is too small",
    "P2005": "No applicable tariff, or the tariff is already in use",
    "P2006": "Rental is closed or missing",
    "P2007": "Repair is closed or missing",
    "23503": "Referenced record is missing or still in use",
    "23505": "Record conflicts with an existing record",
    "23514": "Record violates a data constraint",
    "40001": "Conflicting transaction. Retry the request",
    "40P01": "Conflicting transaction. Retry the request",
}


@app.exception_handler(psycopg.Error)
async def database_error(_: Request, error: psycopg.Error):
    code = error.sqlstate
    if code in DOMAIN_ERRORS:
        return JSONResponse(status_code=409, content={"code": code, "detail": DOMAIN_ERRORS[code]})
    if isinstance(error, psycopg.OperationalError):
        return JSONResponse(status_code=503, content={"detail": "Database is unavailable"})
    return JSONResponse(status_code=500, content={"detail": "Database operation failed"})


def query(statement, values=()):
    with psycopg.connect(
        host=environ["PGHOST"], port=environ.get("PGPORT", "5432"), dbname=environ["PGDATABASE"],
        user=environ["PGUSER"], password=environ["PGPASSWORD"], connect_timeout=5,
        options="-c statement_timeout=10000", row_factory=dict_row,
    ) as connection:
        return connection.execute(statement, values).fetchall()


def one(statement, values):
    rows = query(statement, values)
    if not rows:
        raise HTTPException(404, "Record not found")
    return rows[0]


def list_rows(table, key, sort, direction, limit, offset, filters=None):
    filters = {name: value for name, value in (filters or {}).items() if value is not None}
    where = sql.SQL("")
    if filters:
        where = sql.SQL(" WHERE ") + sql.SQL(" AND ").join(
            sql.SQL("{} = %s").format(sql.Identifier(name)) for name in filters
        )
    statement = sql.SQL("SELECT * FROM {}{} ORDER BY {} {}, {} LIMIT %s OFFSET %s").format(
        sql.Identifier("synthetic", table), where, sql.Identifier(sort),
        sql.SQL("DESC" if direction == "desc" else "ASC"), sql.Identifier(key),
    )
    return query(statement, (*filters.values(), limit, offset))


def read_record(table, key, record_id):
    return one(sql.SQL("SELECT * FROM {} WHERE {} = %s").format(
        sql.Identifier("synthetic", table), sql.Identifier(key)
    ), (record_id,))


def add_record(table, values):
    return one(sql.SQL("INSERT INTO {} ({}) VALUES ({}) RETURNING *").format(
        sql.Identifier("synthetic", table), sql.SQL(", ").join(map(sql.Identifier, values)),
        sql.SQL(", ").join(sql.Placeholder() for _ in values),
    ), tuple(values.values()))


def replace_record(table, key, record_id, values):
    return one(sql.SQL("UPDATE {} SET {} WHERE {} = %s RETURNING *").format(
        sql.Identifier("synthetic", table),
        sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(name)) for name in values),
        sql.Identifier(key),
    ), (*values.values(), record_id))


def delete_record(table, key, record_id):
    one(sql.SQL("DELETE FROM {} WHERE {} = %s RETURNING {}").format(
        sql.Identifier("synthetic", table), sql.Identifier(key), sql.Identifier(key),
    ), (record_id,))
    return Response(status_code=204)


@app.get("/health")
def health():
    query("SELECT display_name FROM synthetic.users LIMIT 0")
    return {"status": "ok"}


@app.get("/customers", tags=["Customers"])
def customers(active: bool | None = None, sort: Literal["user_id", "email"] = "user_id",
              direction: Direction = "asc", limit: Limit = 25, offset: Offset = 0):
    return list_rows("users", "user_id", sort, direction, limit, offset, {"is_active": active})


@app.post("/customers", status_code=201, tags=["Customers"])
def add_customer(body: Customer):
    return add_record("users", body.model_dump())


@app.get("/customers/{customer_id}", tags=["Customers"])
def customer(customer_id: PathId):
    return read_record("users", "user_id", customer_id)


@app.put("/customers/{customer_id}", tags=["Customers"])
def replace_customer(customer_id: PathId, body: Customer):
    return replace_record("users", "user_id", customer_id, body.model_dump())


@app.delete("/customers/{customer_id}", status_code=204, tags=["Customers"])
def delete_customer(customer_id: PathId):
    return delete_record("users", "user_id", customer_id)


@app.get("/stations", tags=["Stations"])
def stations(active: bool | None = None, sort: Literal["station_id", "name", "capacity"] = "station_id",
             direction: Direction = "asc", limit: Limit = 25, offset: Offset = 0):
    return list_rows("stations", "station_id", sort, direction, limit, offset, {"is_active": active})


@app.post("/stations", status_code=201, tags=["Stations"])
def add_station(body: Station):
    return add_record("stations", body.model_dump())


@app.get("/stations/{station_id}", tags=["Stations"])
def station(station_id: PathId):
    return read_record("stations", "station_id", station_id)


@app.put("/stations/{station_id}", tags=["Stations"])
def replace_station(station_id: PathId, body: Station):
    return replace_record("stations", "station_id", station_id, body.model_dump())


@app.delete("/stations/{station_id}", status_code=204, tags=["Stations"])
def delete_station(station_id: PathId):
    return delete_record("stations", "station_id", station_id)


@app.get("/bicycle-types", tags=["Fleet"])
def bicycle_types(sort: Literal["type_id", "name"] = "type_id", direction: Direction = "asc",
                  limit: Limit = 25, offset: Offset = 0):
    return list_rows("bicycle_types", "type_id", sort, direction, limit, offset)


@app.post("/bicycle-types", status_code=201, tags=["Fleet"])
def add_bicycle_type(body: BicycleType):
    return add_record("bicycle_types", body.model_dump())


@app.get("/bicycle-types/{type_id}", tags=["Fleet"])
def bicycle_type(type_id: PathId):
    return read_record("bicycle_types", "type_id", type_id)


@app.put("/bicycle-types/{type_id}", tags=["Fleet"])
def replace_bicycle_type(type_id: PathId, body: BicycleType):
    return replace_record("bicycle_types", "type_id", type_id, body.model_dump())


@app.delete("/bicycle-types/{type_id}", status_code=204, tags=["Fleet"])
def delete_bicycle_type(type_id: PathId):
    return delete_record("bicycle_types", "type_id", type_id)


@app.post("/tariffs", status_code=201, tags=["Fleet"],
          responses={409: {"description": "Unknown bicycle type or duplicate effective time"}})
def add_tariff(body: Tariff):
    """Create a tariff version. Checkout uses the latest version effective at the start of the rental."""
    return one(
        """
        INSERT INTO synthetic.tariffs (type_id, unlock_fee, price_per_minute, valid_from)
        VALUES (%s, %s, %s, coalesce(%s::timestamptz, clock_timestamp()))
        RETURNING *
        """,
        (body.type_id, body.unlock_fee, body.price_per_minute, body.valid_from),
    )


@app.get("/bicycles", tags=["Fleet"])
def bicycles(status: BikeStatus | None = None, type_id: Annotated[int | None, Query(gt=0, le=2**63 - 1)] = None,
             limit: Limit = 25, offset: Offset = 0):
    return list_rows("bicycles", "bicycle_id", "bicycle_id", "asc", limit, offset,
                     {"status": status, "type_id": type_id})


@app.post("/bicycles", status_code=201, tags=["Fleet"])
def register_bicycle(body: RegisterBicycle):
    return one("SELECT synthetic.register_bicycle(%s, %s) AS bicycle_id", (body.type_id, body.station_id))


@app.get("/bicycles/{bicycle_id}", tags=["Fleet"])
def bicycle(bicycle_id: PathId):
    return read_record("bicycles", "bicycle_id", bicycle_id)


@app.post("/rentals", status_code=201, tags=["Rentals"])
def checkout(body: Checkout):
    return one("SELECT * FROM synthetic.start_trip(%s, %s)", (body.user_id, body.bicycle_id))


@app.get("/rentals/{trip_id}", tags=["Rentals"])
def rental(trip_id: PathId):
    return read_record("trips", "trip_id", trip_id)


@app.post("/rentals/{trip_id}/return", tags=["Rentals"])
def return_bicycle(trip_id: PathId, body: StationPlacement):
    return one("SELECT trip_id, extract(epoch FROM duration) AS duration_seconds, amount "
               "FROM synthetic.finish_trip(%s, %s)", (trip_id, body.station_id))


@app.get("/rentals/{trip_id}/payment", tags=["Rentals"])
def payment(trip_id: PathId):
    return read_record("payments", "trip_id", trip_id)


@app.post("/repairs", status_code=201, tags=["Repairs"])
def open_repair(body: StartRepair):
    return one("SELECT synthetic.send_to_maintenance(%s, %s) AS maintenance_id", (body.bicycle_id, body.reason))


@app.get("/repairs/{maintenance_id}", tags=["Repairs"])
def repair(maintenance_id: PathId):
    return read_record("maintenance", "maintenance_id", maintenance_id)


@app.post("/repairs/{maintenance_id}/close", tags=["Repairs"])
def close_repair(maintenance_id: PathId, body: StationPlacement):
    return one("SELECT synthetic.finish_maintenance(%s, %s) AS bicycle_id", (maintenance_id, body.station_id))


@app.get("/reports/inventory", tags=["Reports"])
def inventory(limit: Limit = 25, offset: Offset = 0):
    return list_rows("station_inventory", "station_id", "free_docks", "asc", limit, offset)


@app.get("/reports/open-rentals", tags=["Reports"])
def open_rentals(limit: Limit = 25, offset: Offset = 0):
    return list_rows("open_trip_details", "trip_id", "started_at", "desc", limit, offset)


@app.get("/reports/revenue", tags=["Reports"])
def revenue(limit: Limit = 25, offset: Offset = 0):
    return list_rows("station_daily_revenue", "station_id", "rental_date", "desc", limit, offset)


@app.post("/reports/revenue/refresh", status_code=204, tags=["Reports"])
def refresh_revenue():
    query("SELECT synthetic.refresh_revenue()")
    return Response(status_code=204)
