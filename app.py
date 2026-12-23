import csv
import io
import os
import requests
import zipfile
import json
import time
import threading
import hashlib
from concurrent.futures import ThreadPoolExecutor
import re
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
from flask import Flask, jsonify, request, send_from_directory

app = Flask(__name__)
_ultima_captura_monotonic = 0
_captura_automatica_en_curso = False
_captura_automatica_lock = threading.Lock()

GTFS_URL = "https://ssl.renfe.com/ftransit/Fichero_CER_FOMENTO/fomento_transit.zip"



def read_csv(zf, filename):
    try:
        with zf.open(filename) as f:
            content = io.TextIOWrapper(f, encoding="utf-8-sig")
            reader = csv.DictReader(content)

            if reader.fieldnames:
                reader.fieldnames = [
                    name.strip() if name else name
                    for name in reader.fieldnames
                ]

            return [
                {
                    key.strip() if key else key: (
                        value.strip() if isinstance(value, str) else value
                    )
                    for key, value in row.items()
                    if key is not None
                }
                for row in reader
            ]

    except KeyError:
        return []



def iter_csv(zf, filename):
    try:
        with zf.open(filename) as f:
            content = io.TextIOWrapper(f, encoding="utf-8-sig")
            reader = csv.DictReader(content)

            if reader.fieldnames:
                reader.fieldnames = [
                    name.strip() if name else name
                    for name in reader.fieldnames
                ]

            for row in reader:
                yield {
                    key.strip() if key else key: (
                        value.strip() if isinstance(value, str) else value
                    )
                    for key, value in row.items()
                    if key is not None
                }

    except KeyError:
        return




def get_gtfs():
    if not GTFS_URL:
        raise ValueError(
            "Falta configurar GTFS_URL con la URL oficial del archivo GTFS."
        )

    response = requests.get(GTFS_URL, timeout=60)
    response.raise_for_status()
    return zipfile.ZipFile(io.BytesIO(response.content))



def parse_rt_service_date(trip):
    """Return (ISO date, source) only when the feed explicitly identifies it."""
    raw = str(trip.get("startDate", "") or "").strip()
    if raw:
        for fmt in ("%Y%m%d", "%Y-%m-%d"):
            try:
                return datetime.strptime(raw, fmt).date().isoformat(), "trip.startDate"
            except ValueError:
                continue

    trip_id = str(trip.get("tripId", "") or "").strip()
    match = re.search(r"(\d{4}-\d{2}-\d{2}|\d{8})$", trip_id)
    if match:
        raw = match.group(1)
        for fmt in ("%Y-%m-%d", "%Y%m%d"):
            try:
                return datetime.strptime(raw, fmt).date().isoformat(), "tripId_suffix"
            except ValueError:
                continue

    return None, None


def get_gtfs_route_schedules(origin, destination, travel_date):
    """Read official static GTFS and return only scheduled trips for a route/date."""
    with get_gtfs() as zf:
        stops = read_csv(zf, "stops.txt")
        origin_ids = {
            str(s.get("stop_id", "")) for s in stops
            if origin.casefold() in s.get("stop_name", "").casefold()
        }
        destination_ids = {
            str(s.get("stop_id", "")) for s in stops
            if destination.casefold() in s.get("stop_name", "").casefold()
        }
        if not origin_ids or not destination_ids:
            raise ValueError("No se encontraron las estaciones indicadas en GTFS.")

        stop_names = {str(s.get("stop_id", "")): s.get("stop_name", "") for s in stops}
        relevant_ids = origin_ids | destination_ids
        origin_by_trip = {}
        destination_by_trip = {}

        for row in iter_csv(zf, "stop_times.txt"):
            stop_id = str(row.get("stop_id", ""))
            if stop_id not in relevant_ids:
                continue
            trip_id = row.get("trip_id", "")
            try:
                sequence = int(row.get("stop_sequence", ""))
            except (TypeError, ValueError):
                continue
            item = {
                "sequence": sequence,
                "arrival": row.get("arrival_time", ""),
                "departure": row.get("departure_time", ""),
                "stop_id": stop_id
            }
            if stop_id in origin_ids:
                origin_by_trip.setdefault(trip_id, []).append(item)
            if stop_id in destination_ids:
                destination_by_trip.setdefault(trip_id, []).append(item)

        candidate_ids = set(origin_by_trip) & set(destination_by_trip)
        if not candidate_ids:
            return []

        trips_data = {
            row.get("trip_id", ""): row
            for row in iter_csv(zf, "trips.txt")
            if row.get("trip_id") in candidate_ids
        }
        calendars = read_csv(zf, "calendar.txt")
        exceptions = read_csv(zf, "calendar_dates.txt")
        routes = {r.get("route_id", ""): r for r in read_csv(zf, "routes.txt")}

        results = []
        for trip_id in candidate_ids:
            trip = trips_data.get(trip_id)
            if not trip:
                continue
            service_id = trip.get("service_id", "")
            if (calendars or exceptions) and not active_service(
                service_id, travel_date, calendars, exceptions
            ):
                continue

            valid_pairs = []
            for start in origin_by_trip[trip_id]:
                for end in destination_by_trip[trip_id]:
                    if start["sequence"] < end["sequence"]:
                        valid_pairs.append((start, end))
            if not valid_pairs:
                continue
            start, end = min(valid_pairs, key=lambda pair: pair[0]["sequence"])
            route = routes.get(trip.get("route_id", ""), {})
            results.append({
                "trip_id": trip_id,
                "route_id": trip.get("route_id", ""),
                "linea": route.get("route_short_name") or route.get("route_long_name", ""),
                "salida_teorica": start["departure"] or start["arrival"],
                "llegada_teorica": end["arrival"] or end["departure"],
                "origen": stop_names.get(start["stop_id"], origin),
                "destino": stop_names.get(end["stop_id"], destination),
                "origen_stop_id": start["stop_id"],
                "destino_stop_id": end["stop_id"]
            })

        results.sort(key=lambda item: item["salida_teorica"])
        return results


def match_rt_update_to_schedule(schedule, feeds, requested_date):
    """Match only exact GTFS trip_id values; never infer identity from a suffix."""
    for feed_name, feed in feeds.items():
        for entity in feed.get("entity", []):
            update = entity.get("tripUpdate") or {}
            trip = update.get("trip") or {}
            rt_trip_id = str(trip.get("tripId", "") or "")
            service_date, date_source = parse_rt_service_date(trip)
            if rt_trip_id != str(schedule.get("trip_id", "")):
                continue
            if service_date != requested_date.isoformat():
                continue

            stop_updates = update.get("stopTimeUpdate", []) or []
            origin_id = str(schedule.get("origen_stop_id", ""))
            destination_id = str(schedule.get("destino_stop_id", ""))
            origin_positions = [i for i, stop in enumerate(stop_updates)
                                if str(stop.get("stopId", "")) == origin_id]
            destination_positions = [i for i, stop in enumerate(stop_updates)
                                     if str(stop.get("stopId", "")) == destination_id]
            segment_visible = bool(
                origin_positions and destination_positions
                and min(origin_positions) < min(destination_positions)
            )

            destination_delay = None
            if destination_positions:
                destination_stop = stop_updates[min(destination_positions)]
                arrival = destination_stop.get("arrival", {}) or {}
                departure = destination_stop.get("departure", {}) or {}
                destination_delay = arrival.get("delay")
                if destination_delay is None:
                    destination_delay = departure.get("delay")

            skipped = [
                str(stop.get("stopId", ""))
                for stop in stop_updates
                if stop.get("scheduleRelationship") == "SKIPPED"
            ]
            relation = trip.get("scheduleRelationship", "SCHEDULED")
            return {
                "fuente": feed_name,
                "trip_id_tiempo_real": rt_trip_id,
                "fecha_servicio": service_date,
                "origen_y_destino_presentes_en_feed": segment_visible,
                "retraso_llegada_destino_segundos": destination_delay,
                "retraso_general_tren_segundos": update.get("delay"),
                "estado_viaje": relation,
                "paradas_suprimidas": skipped,
                "fecha_identificada_por": date_source,
                "coincidencia": "trip_id_exacto"
            }
    return None


def active_service(service_id, travel_date, calendars, exceptions):
    day = travel_date.strftime("%A").lower()
    weekday_map = {
        "monday": "monday",
        "tuesday": "tuesday",
        "wednesday": "wednesday",
        "thursday": "thursday",
        "friday": "friday",
        "saturday": "saturday",
        "sunday": "sunday",
    }
    weekday = weekday_map[day]
    date_key = travel_date.strftime("%Y%m%d")
    active = False

    for row in calendars:
        if row["service_id"] == service_id:
            active = (
                row["start_date"] <= date_key <= row["end_date"]
                and row.get(weekday, "0") == "1"
            )
            break

    for row in exceptions:
        if row["service_id"] == service_id and row["date"] == date_key:
            active = row["exception_type"] == "1"

    return active


@app.get("/")
def home():
    return send_from_directory(app.root_path, "index.html")


@app.get("/api/test")
def test():
    return jsonify({"status": "ok", "mensaje": "La aplicación responde"})


@app.get("/api/version")
def version():
    return jsonify({
        "app": "Rodalies Reclama",
        "version": "0.4.0-gps",
        "estado": "seguimiento_gps_por_trayecto_consultado",
        "funciones": {
            "horario_teorico_gtfs": True,
            "posiciones_gps_por_trayecto": True,
            "captura_gtfs_rt": True,
            "cruce_gtfs_rt_por_trip_id_exacto": True,
            "avisos_oficiales": True,
            "cuentas_privadas": False,
            "comunidad_y_chat": False
        },
        "nota": "Las funciones de cuentas, almacenamiento privado y comunidad requieren aplicar la migración SQL y completar la integración de autenticación."
    })



@app.get("/api/horario-teorico")
@app.get("/api/trips")
def trips():
    origin = request.args.get("origin", "").strip().casefold()
    destination = request.args.get("destination", "").strip().casefold()
    date_text = request.args.get("date", "")

    if not origin or not destination or not date_text:
        return jsonify({
            "error": "Indica origin, destination y date (AAAA-MM-DD)."
        }), 400

    try:
        travel_date = date.fromisoformat(date_text)

        with get_gtfs() as zf:
            # Leer las estaciones y buscar los identificadores.
            stops = read_csv(zf, "stops.txt")

            origin_ids = {
                s["stop_id"] for s in stops
                if origin in s.get("stop_name", "").casefold()
            }
            destination_ids = {
                s["stop_id"] for s in stops
                if destination in s.get("stop_name", "").casefold()
            }

            if not origin_ids or not destination_ids:
                return jsonify({
                    "error": "No se han encontrado ambas estaciones.",
                    "origin_matches": [
                        s.get("stop_name", "") for s in stops
                        if origin in s.get("stop_name", "").casefold()
                    ],
                    "destination_matches": [
                        s.get("stop_name", "") for s in stops
                        if destination in s.get("stop_name", "").casefold()
                    ]
                }), 404

            stop_names = {
                s["stop_id"]: s.get("stop_name", "")
                for s in stops
            }
            del stops

            # Conservar solo los viajes que pasan por el origen
            # y el destino, y sus datos mínimos.
            relevant_stops = origin_ids | destination_ids
            origin_by_trip = {}
            destination_by_trip = {}

            for row in iter_csv(zf, "stop_times.txt"):
                stop_id = row.get("stop_id", "")
                if stop_id not in relevant_stops:
                    continue

                trip_id = row.get("trip_id", "")
                try:
                    sequence = int(row.get("stop_sequence", ""))
                except (TypeError, ValueError):
                    continue

                item = (
                    sequence,
                    row.get("departure_time", ""),
                    row.get("arrival_time", ""),
                    stop_id
                )

                if stop_id in origin_ids:
                    origin_by_trip.setdefault(trip_id, []).append(item)

                if stop_id in destination_ids:
                    destination_by_trip.setdefault(trip_id, []).append(item)

            del row

            # Solo necesitamos los viajes candidatos, no todo trips.txt.
            candidate_ids = (
                origin_by_trip.keys() & destination_by_trip.keys()
            )
            if not candidate_ids:
                return jsonify({
                    "origen_consulta": origin,
                    "destino_consulta": destination,
                    "fecha": date_text,
                    "fuente": "GTFS oficial de Renfe",
                    "resultados": [],
                    "total": 0
                })

            trips_data = {
                t["trip_id"]: t
                for t in iter_csv(zf, "trips.txt")
                if t.get("trip_id") in candidate_ids
            }

            calendars = read_csv(zf, "calendar.txt")
            exceptions = read_csv(zf, "calendar_dates.txt")
            routes = read_csv(zf, "routes.txt")

            route_lookup = {
                r["route_id"]: r for r in routes
            }

            results = []
            for trip_id in candidate_ids:
                trip = trips_data.get(trip_id)
                if not trip:
                    continue

                service_id = trip.get("service_id", "")
                if (calendars or exceptions) and not active_service(
                    service_id, travel_date, calendars, exceptions
                ):
                    continue

                route = route_lookup.get(trip.get("route_id", ""), {})

                for start in origin_by_trip[trip_id]:
                    for end in destination_by_trip[trip_id]:
                        if start[0] >= end[0]:
                            continue

                        results.append({
                            "trip_id": trip_id,
                            "route_id": trip.get("route_id", ""),
                            "linea": (
                                route.get("route_short_name")
                                or route.get("route_long_name", "")
                            ),
                            "salida_teorica": start[1],
                            "llegada_teorica": end[2],
                            "origen": stop_names.get(start[3], origin),
                            "destino": stop_names.get(end[3], destination)
                        })

            results.sort(key=lambda r: r["salida_teorica"])

        return jsonify({
            "origen_consulta": origin,
            "destino_consulta": destination,
            "fecha": date_text,
            "fuente": "GTFS oficial de Renfe",
            "resultados": results,
            "total": len(results),
            "nota": (
                "Horarios teóricos; no indican por sí solos "
                "el retraso real."
            )
        })

    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except Exception as exc:
        app.logger.exception("Error consultando GTFS")
        return jsonify({
            "error": "No se pudo consultar el archivo GTFS.",
            "detalle": str(exc)
        }), 502



@app.get("/api/recorrido-teorico-trayecto")
def recorrido_teorico_trayecto():
    """Return official GTFS route geometry, never a live train position."""
    origen = request.args.get("origin", "").strip()
    destino = request.args.get("destination", "").strip()
    fecha_texto = request.args.get("date", "").strip()
    if not origen or not destino or not fecha_texto:
        return jsonify({"error": "Indica origin, destination y date (AAAA-MM-DD)."}), 400
    try:
        fecha_consulta = date.fromisoformat(fecha_texto)
        horarios = get_gtfs_route_schedules(origen, destino, fecha_consulta)
        if not horarios:
            return jsonify({
                "origen": origen, "destino": destino, "fecha": fecha_texto,
                "fuente": "GTFS estático oficial de Renfe",
                "tipo_dato": "recorrido_teorico", "total_trenes": 0,
                "geometria_disponible": False, "puntos": [],
                "nota": "No hay servicios programados para ese trayecto y fecha."
            })
        trip_ids = {str(item.get("trip_id", "")) for item in horarios}
        with get_gtfs() as zf:
            trips = {
                row.get("trip_id", ""): row
                for row in iter_csv(zf, "trips.txt")
                if row.get("trip_id", "") in trip_ids
            }
            stops = {
                str(row.get("stop_id", "")): row
                for row in iter_csv(zf, "stops.txt")
            }
            shape_ids = sorted({
                str(row.get("shape_id", "")).strip()
                for row in trips.values() if row.get("shape_id")
            })
            shape_rows = []
            if shape_ids:
                wanted_shapes = set(shape_ids)
                for row in iter_csv(zf, "shapes.txt"):
                    if str(row.get("shape_id", "")).strip() in wanted_shapes:
                        try:
                            lat = float(row.get("shape_pt_lat", ""))
                            lon = float(row.get("shape_pt_lon", ""))
                            seq = int(row.get("shape_pt_sequence", "0"))
                        except (TypeError, ValueError):
                            continue
                        shape_rows.append({
                            "shape_id": str(row.get("shape_id", "")).strip(),
                            "sequence": seq, "lat": lat, "lon": lon
                        })

            if shape_rows:
                chosen_shape = max(
                    shape_ids,
                    key=lambda sid: sum(1 for point in shape_rows if point["shape_id"] == sid)
                )
                points = [
                    {"lat": point["lat"], "lon": point["lon"]}
                    for point in sorted(
                        (p for p in shape_rows if p["shape_id"] == chosen_shape),
                        key=lambda p: p["sequence"]
                    )
                ]
                # Bound response size while preserving the full route's extent.
                if len(points) > 500:
                    step = (len(points) - 1) / 499
                    points = [points[round(i * step)] for i in range(500)]
                return jsonify({
                    "origen": origen, "destino": destino, "fecha": fecha_texto,
                    "fuente": "shapes.txt del GTFS estático oficial de Renfe",
                    "tipo_dato": "recorrido_teorico_no_posicion_del_tren",
                    "geometria_disponible": True, "metodo": "shape_id",
                    "shape_id": chosen_shape, "total_trenes": len(horarios),
                    "total_shape_ids": len(shape_ids), "total_puntos": len(points),
                    "puntos": points,
                    "nota": "Esta línea representa el trazado ferroviario programado. No indica dónde está un tren ni confirma su circulación."
                })

            # If shapes.txt is absent, use ordered station coordinates from one
            # scheduled trip. This is a station-to-station schematic, not track geometry.
            representative_id = str(horarios[0].get("trip_id", ""))
            stop_rows = []
            for row in iter_csv(zf, "stop_times.txt"):
                if row.get("trip_id") != representative_id:
                    continue
                stop = stops.get(str(row.get("stop_id", "")), {})
                try:
                    lat = float(stop.get("stop_lat", ""))
                    lon = float(stop.get("stop_lon", ""))
                    sequence = int(row.get("stop_sequence", "0"))
                except (TypeError, ValueError):
                    continue
                stop_rows.append({
                    "sequence": sequence, "lat": lat, "lon": lon,
                    "stop_id": str(row.get("stop_id", "")),
                    "stop_name": stop.get("stop_name", "")
                })
            stop_rows.sort(key=lambda p: p["sequence"])
            points = [
                {"lat": p["lat"], "lon": p["lon"],
                 "stop_id": p["stop_id"], "stop_name": p["stop_name"]}
                for p in stop_rows
            ]
            return jsonify({
                "origen": origen, "destino": destino, "fecha": fecha_texto,
                "fuente": "Coordenadas de estaciones del GTFS estático oficial de Renfe",
                "tipo_dato": "esquema_por_estaciones_no_geometria_de_via",
                "geometria_disponible": False, "metodo": "coordenadas_estaciones",
                "shapes_txt_disponible": bool(shape_ids),
                "total_trenes": len(horarios), "total_puntos": len(points),
                "puntos": points,
                "nota": "La línea entre estaciones es solo esquemática; no sigue necesariamente las vías. No indica la posición de un tren."
            })
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except (requests.RequestException, KeyError, TypeError, zipfile.BadZipFile):
        app.logger.exception("Error obteniendo recorrido teórico GTFS")
        return jsonify({"error": "No se pudo consultar la geometría GTFS."}), 502


@app.get("/api/posiciones-trayecto")
def posiciones_trayecto():
    origen = request.args.get("origin", "").strip()
    destino = request.args.get("destination", "").strip()
    fecha_texto = request.args.get("date", "").strip()
    if not origen or not destino or not fecha_texto:
        return jsonify({"error": "Indica origin, destination y date (AAAA-MM-DD)."}), 400
    try:
        fecha_consulta = date.fromisoformat(fecha_texto)
    except ValueError:
        return jsonify({"error": "La fecha debe tener formato AAAA-MM-DD."}), 400
    try:
        horarios = get_gtfs_route_schedules(origen, destino, fecha_consulta)
    except requests.RequestException:
        app.logger.exception("Error consultando GTFS para posiciones")
        return jsonify({"error": "No se pudo consultar el horario oficial GTFS."}), 502
    except (ValueError, KeyError, TypeError):
        app.logger.exception("Error interpretando GTFS para posiciones")
        return jsonify({"error": "No se pudo interpretar el horario oficial."}), 502
    if not horarios:
        return jsonify({"origen": origen, "destino": destino, "fecha": fecha_texto,
                        "total_trenes_consultados": 0, "posiciones": []})
    schedules = {str(x.get("trip_id", "")): x for x in horarios}
    # Renfe's VehiclePosition feed may use a different trip_id namespace.
    # A fallback is allowed only when the vehicle ID embedded in the static
    # GTFS trip_id matches vehicle.vehicle.id and the feed service date is verified.
    schedules_by_vehicle = {}
    for scheduled_trip_id, schedule in schedules.items():
        vehicle_match = re.search(r"X(\d+)R\d+$", scheduled_trip_id)
        if vehicle_match:
            schedules_by_vehicle.setdefault(vehicle_match.group(1), []).append(schedule)
    feeds = {
        "Cercanías": "https://gtfsrt.renfe.com/vehicle_positions.json",
        "Media/Larga distancia": "https://gtfsrt.renfe.com/vehicle_positions_LD.json"
    }
    positions, errors, feed_info = [], {}, {}
    no_date, no_coords, vehicle_matches, ambiguous_vehicle_matches = 0, 0, 0, 0
    for name, url in feeds.items():
        try:
            response = requests.get(url, timeout=20)
            response.raise_for_status()
            feed = response.json()
            header_ts = (feed.get("header") or {}).get("timestamp")
            feed_info[name] = {"timestamp": header_ts, "entidades": len(feed.get("entity", []) or [])}
            for entity in feed.get("entity", []) or []:
                vehicle = entity.get("vehicle") or {}
                trip = vehicle.get("trip") or {}
                trip_id = str(trip.get("tripId", "") or "")
                vehicle_id = str((vehicle.get("vehicle") or {}).get("id", "") or "").strip()
                exact_schedule = schedules.get(trip_id)
                # Prefer the explicit GTFS-RT startDate / date suffix, then the
                # vehicle's own timestamp. A vehicle-ID fallback never bypasses
                # this service-date check.
                service_date, date_source = parse_rt_service_date(trip)
                vehicle_ts = vehicle.get("timestamp")
                try:
                    vehicle_ts = int(vehicle_ts) if vehicle_ts is not None else None
                except (TypeError, ValueError):
                    vehicle_ts = None
                if service_date is None and vehicle_ts is not None:
                    service_date = datetime.fromtimestamp(
                        vehicle_ts, ZoneInfo("Europe/Madrid")
                    ).date().isoformat()
                    date_source = "vehicle.timestamp (Europe/Madrid)"
                if service_date != fecha_texto:
                    no_date += 1
                    continue
                schedule = exact_schedule
                association_method = "trip_id_exacto"
                if schedule is None and vehicle_id:
                    vehicle_candidates = schedules_by_vehicle.get(vehicle_id, [])
                    if len(vehicle_candidates) == 1:
                        schedule = vehicle_candidates[0]
                        association_method = "vehicle_id_exacto_con_fecha_verificada"
                        vehicle_matches += 1
                    elif len(vehicle_candidates) > 1:
                        ambiguous_vehicle_matches += 1
                        continue
                if schedule is None:
                    continue
                pos = vehicle.get("position") or {}
                lat, lon = pos.get("latitude"), pos.get("longitude")
                if lat is None or lon is None:
                    no_coords += 1
                    continue
                try:
                    lat, lon = float(lat), float(lon)
                except (TypeError, ValueError):
                    continue
                if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                    continue
                ts = vehicle_ts or header_ts
                try:
                    ts = int(ts) if ts is not None else None
                except (TypeError, ValueError):
                    ts = None
                age_delta = int(time.time()) - ts if ts else None
                age = max(0, age_delta) if age_delta is not None else None
                positions.append({
                    "trip_id": str(schedule.get("trip_id", trip_id)), "trip_id_feed": trip_id,
                    "metodo_asociacion": association_method,
                    "linea": schedule.get("linea", ""),
                    "origen": schedule.get("origen", origen), "destino": schedule.get("destino", destino),
                    "salida_teorica": schedule.get("salida_teorica", ""),
                    "llegada_teorica": schedule.get("llegada_teorica", ""),
                    "latitude": lat, "longitude": lon, "timestamp": ts, "edad_segundos": age,
                    "estado_antiguedad": ("timestamp_futuro" if age_delta is not None and age_delta < -60 else
                        "actual" if age is not None and age <= 120 else
                        "reciente" if age is not None and age <= 300 else
                        "antigua" if age is not None else "sin_timestamp"),
                    "estado_vehiculo": vehicle.get("currentStatus"), "stop_id": vehicle.get("stopId"),
                    "vehicle_id": vehicle_id,
                    "fuente": name, "fecha_identificada_por": date_source
                })
        except requests.RequestException as exc:
            errors[name] = str(exc)
        except (ValueError, TypeError, AttributeError) as exc:
            errors[name] = str(exc)
    unique = {}
    for item in positions:
        old = unique.get(item["trip_id"])
        if old is None or (item.get("timestamp") or 0) > (old.get("timestamp") or 0):
            unique[item["trip_id"]] = item
    result = sorted(unique.values(), key=lambda x: x.get("salida_teorica", ""))

    # Enrich only exact trip_id + verifiable service-date matches from TripUpdates.
    update_feeds = {
        "Cercanías": "https://gtfsrt.renfe.com/trip_updates.json",
        "Media/Larga distancia": "https://gtfsrt.renfe.com/trip_updates_LD.json"
    }

    def fetch_update_feed(item):
        feed_name, feed_url = item
        response = requests.get(feed_url, timeout=15)
        response.raise_for_status()
        return feed_name, response.json()

    updates_by_trip = {}
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            fetched = list(pool.map(fetch_update_feed, update_feeds.items()))
        for feed_name, feed in fetched:
            feed_header_ts = (feed.get("header") or {}).get("timestamp")
            try:
                feed_header_ts = int(feed_header_ts) if feed_header_ts is not None else None
            except (TypeError, ValueError):
                feed_header_ts = None
            feed_header_date = (
                datetime.fromtimestamp(feed_header_ts, ZoneInfo("Europe/Madrid")).date().isoformat()
                if feed_header_ts is not None else None
            )
            for entity in feed.get("entity", []) or []:
                update = entity.get("tripUpdate") or {}
                trip = update.get("trip") or {}
                update_trip_id = str(trip.get("tripId", "") or "")
                service_date, date_source = parse_rt_service_date(trip)
                update_ts = update.get("timestamp")
                try:
                    update_ts = int(update_ts) if update_ts is not None else None
                except (TypeError, ValueError):
                    update_ts = None
                if service_date is None and update_ts is not None:
                    service_date = datetime.fromtimestamp(
                        update_ts, ZoneInfo("Europe/Madrid")
                    ).date().isoformat()
                    date_source = "tripUpdate.timestamp (Europe/Madrid)"
                # Last-resort date evidence: the exact trip_id is present in
                # the current feed snapshot and its header timestamp is on the
                # requested local service date. Never use this for a different date.
                if service_date is None and feed_header_date == fecha_texto:
                    service_date = feed_header_date
                    date_source = "feed.header.timestamp (Europe/Madrid)"
                if service_date != fecha_texto or not update_trip_id:
                    continue
                updates_by_trip[update_trip_id] = {
                    "update": update, "feed": feed_name,
                    "fecha_identificada_por": date_source,
                    "timestamp": update_ts
                }
    except (requests.RequestException, ValueError, TypeError, AttributeError) as exc:
        errors["TripUpdates"] = str(exc)

    for item in result:
        matched = updates_by_trip.get(item["trip_id"])
        if not matched:
            item["retraso_llegada_destino_segundos"] = None
            item["estado_viaje_tiempo_real"] = "sin_coincidencia_verificable"
            item["estado_dato_retraso"] = "sin_actualizacion_del_viaje"
            item["fuente_retraso"] = None
            item["paradas_actualizadas"] = []
            item["parada_destino_suprimida"] = False
            continue

        update = matched["update"]
        destination_id = str(schedules[item["trip_id"]].get("destino_stop_id", ""))
        stop_updates = update.get("stopTimeUpdate", []) or []
        destination_updates = [
            stop for stop in stop_updates
            if str(stop.get("stopId", "")) == destination_id
        ]
        delay_seconds = None
        if destination_updates:
            arrival = destination_updates[0].get("arrival", {}) or {}
            departure = destination_updates[0].get("departure", {}) or {}
            delay_seconds = arrival.get("delay")
            if delay_seconds is None:
                delay_seconds = departure.get("delay")

        item["retraso_llegada_destino_segundos"] = delay_seconds
        item["estado_viaje_tiempo_real"] = (
            (update.get("trip") or {}).get("scheduleRelationship", "SCHEDULED")
        )
        item["estado_dato_retraso"] = (
            "retraso_disponible" if delay_seconds is not None else
            "parada_destino_sin_dato" if destination_updates else
            "actualizacion_sin_parada_destino"
        )
        item["fuente_retraso"] = matched["feed"]
        item["fecha_identificada_por_trip_update"] = matched["fecha_identificada_por"]
        item["timestamp_actualizacion_tiempo_real"] = matched["timestamp"]
        item["paradas_actualizadas"] = [
            {
                "stop_id": stop.get("stopId"),
                "arrival_delay_segundos": (stop.get("arrival") or {}).get("delay"),
                "departure_delay_segundos": (stop.get("departure") or {}).get("delay"),
                "schedule_relationship": stop.get("scheduleRelationship")
            }
            for stop in stop_updates[:30]
        ]
        item["parada_destino_suprimida"] = any(
            str(stop.get("stopId", "")) == destination_id
            and stop.get("scheduleRelationship") == "SKIPPED"
            for stop in stop_updates
        )

    return jsonify({
        "origen": origen, "destino": destino, "fecha": fecha_texto,
        "fuente_horario": "GTFS estático oficial de Renfe",
        "fuente_posiciones": "Feeds GTFS-Realtime VehiclePosition de Renfe",
        "total_trenes_consultados": len(horarios), "total_posiciones_disponibles": len(result),
        "posiciones": result, "feeds": feed_info, "errores_feeds": errors,
        "coincidencias_por_vehicle_id": vehicle_matches,
        "coincidencias_ambiguas_por_vehicle_id": ambiguous_vehicle_matches,
        "coincidencias_sin_fecha_verificable": no_date, "coincidencias_sin_coordenadas": no_coords,
        "nota": "Solo se muestran posiciones con trip_id exacto y fecha verificable: startDate del feed o, si falta, timestamp propio del vehículo en Europe/Madrid. No se interpola ni inventa ninguna ubicación."
    })





@app.get("/api/diagnostico-posiciones-trayecto")
def diagnostico_posiciones_trayecto():
    """Compare static GTFS trip_ids with IDs exposed by Renfe VehiclePositions."""
    origen = request.args.get("origin", "").strip()
    destino = request.args.get("destination", "").strip()
    fecha_texto = request.args.get("date", "").strip()
    if not origen or not destino or not fecha_texto:
        return jsonify({"error": "Indica origin, destination y date (AAAA-MM-DD)."}), 400
    try:
        fecha_consulta = date.fromisoformat(fecha_texto)
        horarios = get_gtfs_route_schedules(origen, destino, fecha_consulta)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except (requests.RequestException, KeyError, TypeError, zipfile.BadZipFile):
        app.logger.exception("Error preparando diagnóstico de IDs GPS")
        return jsonify({"error": "No se pudo consultar el horario GTFS."}), 502

    scheduled_ids = {str(item.get("trip_id", "")).strip() for item in horarios}
    scheduled_ids.discard("")
    feeds = {
        "Cercanías": "https://gtfsrt.renfe.com/vehicle_positions.json",
        "Media/Larga distancia": "https://gtfsrt.renfe.com/vehicle_positions_LD.json"
    }
    feed_results = {}
    all_feed_ids = set()
    for name, url in feeds.items():
        try:
            response = requests.get(url, timeout=20)
            response.raise_for_status()
            feed = response.json()
            entities = feed.get("entity", []) or []
            ids = []
            without_trip = 0
            examples = []
            for entity in entities:
                vehicle = entity.get("vehicle") or {}
                trip = vehicle.get("trip") or {}
                trip_id = str(trip.get("tripId", "") or "").strip()
                if not trip_id:
                    without_trip += 1
                else:
                    ids.append(trip_id)
                    all_feed_ids.add(trip_id)
                if len(examples) < 20:
                    position = vehicle.get("position") or {}
                    vehicle_info = vehicle.get("vehicle") or {}
                    examples.append({
                        "entity_id": entity.get("id"),
                        "trip_id": trip_id or None,
                        "route_id": trip.get("routeId"),
                        "start_time": trip.get("startTime"),
                        "start_date": trip.get("startDate"),
                        "schedule_relationship": trip.get("scheduleRelationship"),
                        "vehicle_id": vehicle_info.get("id"),
                        "vehicle_label": vehicle_info.get("label"),
                        "timestamp": vehicle.get("timestamp"),
                        "current_stop_sequence": vehicle.get("currentStopSequence"),
                        "stop_id": vehicle.get("stopId"),
                        "current_status": vehicle.get("currentStatus"),
                        "latitude": position.get("latitude"),
                        "longitude": position.get("longitude"),
                        "bearing": position.get("bearing"),
                        "speed": position.get("speed"),
                        "has_coordinates": bool(position)
                    })
            feed_header = feed.get("header") or {}
            feed_results[name] = {
                "estado": "ok",
                "feed_timestamp": feed_header.get("timestamp"),
                "entidades": len(entities),
                "entidades_con_trip_id": len(ids),
                "entidades_sin_trip_id": without_trip,
                "coincidencias_trip_id_exacto": len(scheduled_ids.intersection(ids)),
                "ejemplos": examples
            }
        except (requests.RequestException, ValueError, TypeError, AttributeError) as exc:
            feed_results[name] = {"estado": "error", "detalle": str(exc)}

    exact = sorted(scheduled_ids.intersection(all_feed_ids))
    return jsonify({
        "origen": origen,
        "destino": destino,
        "fecha": fecha_texto,
        "total_trenes_programados": len(scheduled_ids),
        "total_trip_id_distintos_en_feeds": len(all_feed_ids),
        "coincidencias_trip_id_exacto": len(exact),
        "trip_id_coincidentes": exact[:50],
        "trip_id_programados_no_encontrados_en_feeds": sorted(scheduled_ids - all_feed_ids)[:50],
        "trip_id_en_feeds_no_programados_en_trayecto": sorted(all_feed_ids - scheduled_ids)[:50],
        "feeds": feed_results,
        "muestra_trip_id_programados": sorted(scheduled_ids)[:50],
        "nota": "Diagnóstico de identificadores únicamente. No relaja el filtro GPS, no estima posiciones y no modifica el histórico."
    })





@app.route("/api/historico-gps", methods=["GET", "POST"])
def historico_gps():
    """Private server-side history for GPS observations of queried trains."""
    supabase_url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    supabase_key = os.environ.get("SUPABASE_KEY", "")
    if not supabase_url or not supabase_key:
        return jsonify({"error": "Supabase no está configurado en el servidor."}), 503

    table_url = f"{supabase_url}/rest/v1/gps_trayecto_capturas"
    # Supabase sb_secret_* keys are API keys, not JWTs.
    # Send them only through the apikey header.
    headers = {
        "apikey": supabase_key,
        "Content-Type": "application/json"
    }

    if request.method == "POST":
        data = request.get_json(silent=True) or {}
        service_date = str(data.get("date", "")).strip()
        origin = str(data.get("origin", "")).strip()
        destination = str(data.get("destination", "")).strip()
        positions = data.get("positions", [])
        try:
            date.fromisoformat(service_date)
        except ValueError:
            return jsonify({"error": "Fecha de servicio no válida."}), 400
        if not origin or not destination or not isinstance(positions, list):
            return jsonify({"error": "Faltan origen, destino o posiciones."}), 400
        rows = []
        captured_at = datetime.now(timezone.utc).isoformat()
        for p in positions[:100]:
            if not isinstance(p, dict):
                continue
            trip_id = str(p.get("trip_id", "")).strip()
            try:
                position_ts = int(p.get("timestamp"))
                lat = float(p.get("latitude"))
                lon = float(p.get("longitude"))
            except (TypeError, ValueError):
                continue
            if not trip_id or not (-90 <= lat <= 90 and -180 <= lon <= 180):
                continue
            rows.append({
                "captured_at": captured_at,
                "service_date": service_date,
                "origin": origin,
                "destination": destination,
                "trip_id": trip_id,
                "line": str(p.get("linea") or "")[:40],
                "scheduled_departure": str(p.get("salida_teorica") or "")[:20],
                "scheduled_arrival": str(p.get("llegada_teorica") or "")[:20],
                "latitude": lat,
                "longitude": lon,
                "position_timestamp": position_ts,
                "vehicle_id": str(p.get("vehicle_id") or "")[:80] or None,
                "stop_id": str(p.get("stop_id") or "")[:40] or None,
                "vehicle_status": str(p.get("estado_vehiculo") or "")[:40] or None,
                "feed_source": str(p.get("fuente") or "")[:80] or None,
                "delay_state": str(p.get("estado_dato_retraso") or "")[:80] or None,
                "destination_delay_seconds": p.get("retraso_llegada_destino_segundos"),
                "trip_status": str(p.get("estado_viaje_tiempo_real") or "")[:80] or None,
                "updated_stops": p.get("paradas_actualizadas") if isinstance(p.get("paradas_actualizadas"), list) else []
            })
        if not rows:
            return jsonify({"status": "sin_datos", "guardados": 0, "mensaje": "No hay posiciones verificables que guardar."}), 200
        try:
            response = requests.post(
                table_url,
                params={"on_conflict": "trip_id,service_date,position_timestamp"},
                headers={**headers, "Prefer": "resolution=ignore-duplicates,return=representation"},
                json=rows,
                timeout=25
            )
            response.raise_for_status()
            inserted = response.json() if response.content else []
            return jsonify({
                "status": "ok",
                "recibidos": len(rows),
                "guardados": len(inserted) if isinstance(inserted, list) else 0,
                "captured_at": captured_at,
                "mensaje": "Observaciones GPS verificables guardadas; duplicados ignorados."
            }), 201
        except requests.RequestException as exc:
            upstream = getattr(exc, "response", None)
            if upstream is not None:
                app.logger.error(
                    "Supabase GPS POST rechazado: status=%s body=%s",
                    upstream.status_code, (upstream.text or "")[:1000]
                )
            app.logger.exception("Error guardando histórico GPS")
            return jsonify({"error": "No se pudo guardar el histórico GPS en Supabase."}), 502

    service_date = request.args.get("date", "").strip()
    origin = request.args.get("origin", "").strip()
    destination = request.args.get("destination", "").strip()
    if not service_date or not origin or not destination:
        return jsonify({"error": "Indica date, origin y destination."}), 400
    try:
        date.fromisoformat(service_date)
    except ValueError:
        return jsonify({"error": "Fecha de servicio no válida."}), 400
    try:
        response = requests.get(
            table_url,
            params={
                "select": "captured_at,service_date,origin,destination,trip_id,line,scheduled_departure,scheduled_arrival,latitude,longitude,position_timestamp,vehicle_id,stop_id,vehicle_status,feed_source,delay_state,destination_delay_seconds,trip_status,updated_stops",
                "service_date": f"eq.{service_date}",
                "origin": f"eq.{origin}",
                "destination": f"eq.{destination}",
                "order": "position_timestamp.asc",
                "limit": "2000"
            },
            headers=headers,
            timeout=25
        )
        response.raise_for_status()
        records = response.json()
        return jsonify({
            "status": "ok",
            "total": len(records) if isinstance(records, list) else 0,
            "registros": records if isinstance(records, list) else []
        })
    except requests.RequestException as exc:
        upstream = getattr(exc, "response", None)
        if upstream is not None:
            app.logger.error(
                "Supabase GPS GET rechazado: status=%s body=%s",
                upstream.status_code, (upstream.text or "")[:1000]
            )
        app.logger.exception("Error leyendo histórico GPS")
        return jsonify({"error": "No se pudo consultar el histórico GPS en Supabase."}), 502




@app.route("/api/historico-oficial-trayecto", methods=["GET", "POST"])
def historico_oficial_trayecto():
    """Guarda capturas de cobertura y actualizaciones oficiales GTFS-RT del trayecto."""
    supabase_url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    supabase_key = os.environ.get("SUPABASE_KEY", "")
    if not supabase_url or not supabase_key:
        return jsonify({"error": "Supabase no está configurado en el servidor."}), 503
    table_url = f"{supabase_url}/rest/v1/gtfs_rt_trayecto_capturas"
    headers = {"apikey": supabase_key, "Content-Type": "application/json"}

    if request.method == "GET":
        service_date = request.args.get("date", "").strip()
        origin = request.args.get("origin", "").strip()
        destination = request.args.get("destination", "").strip()
        if not service_date or not origin or not destination:
            return jsonify({"error": "Indica date, origin y destination."}), 400
        try:
            date.fromisoformat(service_date)
            response = requests.get(
                table_url,
                params={
                    "select": "captured_at,service_date,origin,destination,scheduled_trains,exact_updates,no_exact_updates,feeds,trains,alerts",
                    "service_date": f"eq.{service_date}",
                    "origin": f"eq.{origin}",
                    "destination": f"eq.{destination}",
                    "order": "captured_at.desc",
                    "limit": "500"
                },
                headers=headers,
                timeout=25
            )
            response.raise_for_status()
            records = response.json()
            return jsonify({"status": "ok", "total": len(records) if isinstance(records, list) else 0,
                            "registros": records if isinstance(records, list) else []})
        except ValueError:
            return jsonify({"error": "Fecha de servicio no válida."}), 400
        except requests.RequestException as exc:
            upstream = getattr(exc, "response", None)
            if upstream is not None:
                app.logger.error("Supabase oficial GET rechazado: status=%s body=%s",
                                 upstream.status_code, (upstream.text or "")[:1000])
            app.logger.exception("Error leyendo histórico oficial GTFS-RT")
            return jsonify({"error": "No se pudo consultar el histórico oficial."}), 502

    data = request.get_json(silent=True) or {}
    origin = str(data.get("origin", "")).strip()
    destination = str(data.get("destination", "")).strip()
    service_date = str(data.get("date", "")).strip()
    if not origin or not destination or not service_date:
        return jsonify({"error": "Indica origin, destination y date."}), 400
    try:
        date.fromisoformat(service_date)
    except ValueError:
        return jsonify({"error": "Fecha de servicio no válida."}), 400
    try:
        schedules = get_gtfs_route_schedules(origin, destination, date.fromisoformat(service_date))
    except Exception:
        app.logger.exception("No se pudieron consultar horarios para histórico oficial")
        return jsonify({"error": "No se pudieron consultar los horarios GTFS."}), 502

    feed_urls = {
        "Cercanías": "https://gtfsrt.renfe.com/trip_updates.json",
        "Media/Larga distancia": "https://gtfsrt.renfe.com/trip_updates_LD.json"
    }
    feed_info, errors, by_trip = {}, {}, {}
    for feed_name, url in feed_urls.items():
        try:
            response = requests.get(url, timeout=20)
            response.raise_for_status()
            feed = response.json()
            entities = feed.get("entity", []) or []
            feed_info[feed_name] = {
                "timestamp_feed": (feed.get("header") or {}).get("timestamp"),
                "entidades": len(entities)
            }
            for entity in entities:
                update = entity.get("tripUpdate") or {}
                trip = update.get("trip") or {}
                rt_trip_id = str(trip.get("tripId", "") or "").strip()
                if not rt_trip_id:
                    continue
                update_ts = update.get("timestamp")
                try:
                    update_ts = int(update_ts) if update_ts is not None else None
                except (TypeError, ValueError):
                    update_ts = None
                rt_date, date_source = parse_rt_service_date(trip)
                if rt_date is None and update_ts is not None:
                    rt_date = datetime.fromtimestamp(update_ts, ZoneInfo("Europe/Madrid")).date().isoformat()
                    date_source = "tripUpdate.timestamp (Europe/Madrid)"
                by_trip.setdefault(rt_trip_id, []).append({
                    "feed": feed_name,
                    "entity_id": entity.get("id"),
                    "service_date": rt_date,
                    "date_source": date_source,
                    "update_timestamp": update_ts,
                    "vehicle_id": ((update.get("vehicle") or {}).get("id")),
                    "relationship": trip.get("scheduleRelationship") or "SCHEDULED",
                    "general_delay_seconds": update.get("delay"),
                    "stop_updates": [
                        {
                            "stop_id": stop.get("stopId"),
                            "arrival_delay_seconds": (stop.get("arrival") or {}).get("delay"),
                            "departure_delay_seconds": (stop.get("departure") or {}).get("delay"),
                            "relationship": stop.get("scheduleRelationship")
                        }
                        for stop in (update.get("stopTimeUpdate") or [])[:50]
                    ]
                })
        except (requests.RequestException, ValueError, TypeError, AttributeError) as exc:
            errors[feed_name] = str(exc)

    train_records = []
    exact_updates = 0
    no_exact_updates = 0
    for schedule in schedules:
        trip_id = str(schedule.get("trip_id", "")).strip()
        candidates = by_trip.get(trip_id, [])
        verified = [item for item in candidates if item.get("service_date") == service_date]
        unknown_date = [item for item in candidates if item.get("service_date") is None]
        other_date = [item for item in candidates if item.get("service_date") not in (None, service_date)]
        if verified:
            item = max(verified, key=lambda x: x.get("update_timestamp") or 0)
            status = "actualizacion_oficial_fecha_verificada"
            exact_updates += 1
            update_data = item
        elif unknown_date:
            status = "trip_id_exacto_fecha_no_verificable"
            no_exact_updates += 1
            update_data = unknown_date[0]
        elif other_date:
            status = "trip_id_exacto_otra_fecha"
            no_exact_updates += 1
            update_data = other_date[0]
        else:
            status = "sin_actualizacion_exacta"
            no_exact_updates += 1
            update_data = None
        train_records.append({
            "trip_id": trip_id,
            "line": schedule.get("linea"),
            "scheduled_departure": schedule.get("salida_teorica"),
            "scheduled_arrival": schedule.get("llegada_teorica"),
            "origin_stop_id": schedule.get("origen_stop_id"),
            "destination_stop_id": schedule.get("destino_stop_id"),
            "status": status,
            "update": update_data
        })

    alerts_data = {"timestamp_feed": None, "entidades": 0, "avisos": []}
    try:
        alert_response = requests.get("https://gtfsrt.renfe.com/alerts.json", timeout=20)
        alert_response.raise_for_status()
        alert_feed = alert_response.json()
        alert_entities = alert_feed.get("entity", []) or []
        alerts_data["timestamp_feed"] = (alert_feed.get("header") or {}).get("timestamp")
        alerts_data["entidades"] = len(alert_entities)
        for entity in alert_entities[:200]:
            alert = entity.get("alert") or {}
            def translated_text(value):
                translations = (value or {}).get("translation") or []
                return next((str(t.get("text")) for t in translations if t.get("text")), None)
            alerts_data["avisos"].append({
                "entity_id": entity.get("id"),
                "header": translated_text(alert.get("headerText")),
                "description": translated_text(alert.get("descriptionText")),
                "cause": alert.get("cause"),
                "effect": alert.get("effect"),
                "active_period": alert.get("activePeriod") or [],
                "informed_entities": alert.get("informedEntity") or []
            })
    except (requests.RequestException, ValueError, TypeError, AttributeError) as exc:
        errors["Avisos"] = str(exc)

    captured_at = datetime.now(timezone.utc).isoformat()
    row = {
        "captured_at": captured_at,
        "service_date": service_date,
        "origin": origin,
        "destination": destination,
        "scheduled_trains": len(schedules),
        "exact_updates": exact_updates,
        "no_exact_updates": no_exact_updates,
        "feeds": {"trip_updates": feed_info, "errors": errors},
        "trains": train_records,
        "alerts": alerts_data
    }
    try:
        saved = requests.post(
            table_url,
            headers={**headers, "Prefer": "return=representation"},
            json=row,
            timeout=25
        )
        saved.raise_for_status()
        records = saved.json() if saved.content else []
        return jsonify({
            "status": "ok",
            "captured_at": captured_at,
            "scheduled_trains": len(schedules),
            "exact_updates": exact_updates,
            "no_exact_updates": no_exact_updates,
            "alerts": alerts_data["entidades"],
            "guardados": len(records) if isinstance(records, list) else 1,
            "feed_errors": errors,
            "note": "La ausencia de una actualización exacta no demuestra puntualidad ni cancelación."
        }), 201
    except requests.RequestException as exc:
        upstream = getattr(exc, "response", None)
        if upstream is not None:
            app.logger.error("Supabase oficial POST rechazado: status=%s body=%s",
                             upstream.status_code, (upstream.text or "")[:1000])
        app.logger.exception("Error guardando histórico oficial GTFS-RT")
        return jsonify({"error": "No se pudo guardar el histórico oficial."}), 502


@app.get("/api/diagnostico-trip-updates-trayecto")
def diagnostico_trip_updates_trayecto():
    """Compara todos los trenes de un trayecto con TripUpdates; no inventa retrasos."""
    origen = request.args.get("origin", "").strip()
    destino = request.args.get("destination", "").strip()
    fecha_texto = request.args.get("date", "").strip()
    if not origen or not destino or not fecha_texto:
        return jsonify({"error": "Indica origin, destination y date (AAAA-MM-DD)."}), 400
    try:
        fecha_consulta = date.fromisoformat(fecha_texto)
    except ValueError:
        return jsonify({"error": "La fecha debe tener formato AAAA-MM-DD."}), 400

    try:
        horarios = get_gtfs_route_schedules(origen, destino, fecha_consulta)
    except Exception:
        app.logger.exception("Error obteniendo horarios para diagnóstico TripUpdates")
        return jsonify({"error": "No se pudieron consultar los horarios GTFS."}), 502

    feeds = {
        "Cercanías": "https://gtfsrt.renfe.com/trip_updates.json",
        "Media/Larga distancia": "https://gtfsrt.renfe.com/trip_updates_LD.json"
    }
    feed_info, errores, entities_by_trip = {}, {}, {}
    feed_samples = []
    exact_ids_without_date = {}
    exact_ids_other_date = {}

    for feed_name, url in feeds.items():
        try:
            response = requests.get(url, timeout=20)
            response.raise_for_status()
            feed = response.json()
            entities = feed.get("entity", []) or []
            feed_info[feed_name] = {
                "timestamp_feed": (feed.get("header") or {}).get("timestamp"),
                "entidades": len(entities)
            }
            for entity in entities:
                update = entity.get("tripUpdate") or {}
                trip = update.get("trip") or {}
                rt_trip_id = str(trip.get("tripId", "") or "").strip()
                if not rt_trip_id:
                    continue
                vehicle = update.get("vehicle") or {}
                update_ts = update.get("timestamp")
                try:
                    update_ts = int(update_ts) if update_ts is not None else None
                except (TypeError, ValueError):
                    update_ts = None

                service_date, date_source = parse_rt_service_date(trip)
                if service_date is None and update_ts is not None:
                    service_date = datetime.fromtimestamp(
                        update_ts, ZoneInfo("Europe/Madrid")
                    ).date().isoformat()
                    date_source = "tripUpdate.timestamp (Europe/Madrid)"

                record = {
                    "feed": feed_name,
                    "entity_id": entity.get("id"),
                    "trip_id": rt_trip_id,
                    "service_date": service_date,
                    "date_source": date_source,
                    "update_timestamp": update_ts,
                    "vehicle_id": (vehicle.get("id") or None),
                    "trip_relationship": trip.get("scheduleRelationship") or "SCHEDULED",
                    "general_delay_seconds": update.get("delay"),
                    "stop_updates": update.get("stopTimeUpdate", []) or []
                }
                entities_by_trip.setdefault(rt_trip_id, []).append(record)
                feed_samples.append({
                    "feed": feed_name,
                    "entity_id": entity.get("id"),
                    "trip_id": rt_trip_id,
                    "service_date": service_date,
                    "date_source": date_source,
                    "update_timestamp": update_ts,
                    "vehicle_id": (vehicle.get("id") or None),
                    "trip_relationship": record["trip_relationship"],
                    "general_delay_seconds": record["general_delay_seconds"],
                    "stop_updates": [
                        {
                            "stop_id": stop.get("stopId"),
                            "arrival_delay_seconds": (stop.get("arrival") or {}).get("delay"),
                            "departure_delay_seconds": (stop.get("departure") or {}).get("delay"),
                            "relationship": stop.get("scheduleRelationship")
                        }
                        for stop in record["stop_updates"][:15]
                    ]
                })

        except (requests.RequestException, ValueError, TypeError, AttributeError) as exc:
            errores[feed_name] = str(exc)

    trains = []
    counts = {
        "horarios_programados": len(horarios),
        "coincidencias_trip_id_y_fecha": 0,
        "coincidencias_trip_id_sin_fecha_verificable": 0,
        "coincidencias_trip_id_otra_fecha": 0,
        "sin_actualizacion_exacta": 0,
        "con_retraso_en_parada_destino": 0,
        "actualizacion_sin_parada_destino": 0,
        "parada_destino_sin_valor_retraso": 0,
        "cancelados": 0
    }

    for schedule in horarios:
        trip_id = str(schedule.get("trip_id", ""))
        candidates = entities_by_trip.get(trip_id, [])
        verified = [
            item for item in candidates
            if item.get("service_date") == fecha_texto
        ]
        unknown_date = [item for item in candidates if item.get("service_date") is None]
        other_date = [
            item for item in candidates
            if item.get("service_date") not in (None, fecha_texto)
        ]

        if verified:
            item = max(verified, key=lambda x: x.get("update_timestamp") or 0)
            destination_id = str(schedule.get("destino_stop_id", ""))
            destination_updates = [
                stop for stop in item["stop_updates"]
                if str(stop.get("stopId", "")) == destination_id
            ]
            destination_delay = None
            if destination_updates:
                stop = destination_updates[-1]
                destination_delay = (stop.get("arrival") or {}).get("delay")
                if destination_delay is None:
                    destination_delay = (stop.get("departure") or {}).get("delay")

            relation = str(item.get("trip_relationship") or "SCHEDULED").upper()
            if relation == "CANCELED":
                status = "cancelado_segun_feed"
                counts["cancelados"] += 1
            elif destination_delay is not None:
                status = "retraso_disponible_en_destino"
                counts["con_retraso_en_parada_destino"] += 1
            elif destination_updates:
                status = "parada_destino_presente_sin_retraso"
                counts["parada_destino_sin_valor_retraso"] += 1
            else:
                status = "actualizacion_sin_parada_destino"
                counts["actualizacion_sin_parada_destino"] += 1
            counts["coincidencias_trip_id_y_fecha"] += 1
            update_summary = {
                "estado_dato": status,
                "feed": item["feed"],
                "entity_id": item["entity_id"],
                "trip_id": item["trip_id"],
                "fecha_servicio": item["service_date"],
                "fecha_identificada_por": item["date_source"],
                "timestamp_actualizacion": item["update_timestamp"],
                "vehicle_id": item["vehicle_id"],
                "estado_viaje": relation,
                "retraso_general_segundos": item["general_delay_seconds"],
                "retraso_llegada_destino_segundos": destination_delay,
                "paradas_actualizadas": [
                    {
                        "stop_id": stop.get("stopId"),
                        "arrival_delay_segundos": (stop.get("arrival") or {}).get("delay"),
                        "departure_delay_segundos": (stop.get("departure") or {}).get("delay"),
                        "schedule_relationship": stop.get("scheduleRelationship")
                    }
                    for stop in item["stop_updates"][:30]
                ]
            }
        elif unknown_date:
            counts["coincidencias_trip_id_sin_fecha_verificable"] += 1
            update_summary = {
                "estado_dato": "trip_id_exacto_pero_fecha_no_verificable",
                "coincidencias": [
                    {
                        "feed": item["feed"],
                        "entity_id": item["entity_id"],
                        "timestamp_actualizacion": item["update_timestamp"],
                        "vehicle_id": item["vehicle_id"],
                        "numero_paradas_actualizadas": len(item["stop_updates"])
                    } for item in unknown_date[:5]
                ]
            }
        elif other_date:
            counts["coincidencias_trip_id_otra_fecha"] += 1
            update_summary = {
                "estado_dato": "trip_id_exacto_pero_otra_fecha",
                "fechas_en_feed": sorted(set(
                    item.get("service_date") for item in other_date
                    if item.get("service_date")
                ))
            }
        else:
            counts["sin_actualizacion_exacta"] += 1
            update_summary = {"estado_dato": "sin_actualizacion_exacta"}

        trains.append({
            "trip_id": trip_id,
            "linea": schedule.get("linea"),
            "salida_teorica": schedule.get("salida_teorica"),
            "llegada_teorica": schedule.get("llegada_teorica"),
            "origen_stop_id": schedule.get("origen_stop_id"),
            "destino_stop_id": schedule.get("destino_stop_id"),
            "actualizacion": update_summary
        })

    return jsonify({
        "origen": origen,
        "destino": destino,
        "fecha": fecha_texto,
        "fuente_horarios": "GTFS estático oficial de Renfe",
        "fuentes_tiempo_real": list(feeds.keys()),
        "feeds": feed_info,
        "resumen": counts,
        "trenes": trains,
        "muestras_feeds": feed_samples[:100],
        "errores_feeds": errores,
        "nota": "Solo se considera coincidencia válida la combinación de trip_id exacto y fecha de servicio verificable. Un estado SCHEDULED no demuestra puntualidad. Los retrasos solo se muestran si el feed aporta un valor explícito."
    })


@app.get("/api/diagnostico-trip-updates")
def diagnostico_trip_updates():
    """Diagnóstico de coincidencias GTFS-RT por trip_id y vehicle_id; no calcula retrasos."""
    trip_id_consulta = request.args.get("trip_id", "").strip()
    vehicle_id_consulta = request.args.get("vehicle_id", "").strip()
    fecha_consulta = request.args.get("date", "").strip()
    if not trip_id_consulta or not fecha_consulta:
        return jsonify({"error": "Indica trip_id y date (AAAA-MM-DD).", "ejemplo": "/api/diagnostico-trip-updates?trip_id=...&vehicle_id=...&date=AAAA-MM-DD"}), 400
    try:
        date.fromisoformat(fecha_consulta)
    except ValueError:
        return jsonify({"error": "La fecha debe tener formato AAAA-MM-DD."}), 400

    feeds = {
        "Cercanías": "https://gtfsrt.renfe.com/trip_updates.json",
        "Media/Larga distancia": "https://gtfsrt.renfe.com/trip_updates_LD.json"
    }
    resultados, errores, info = [], {}, {}
    for nombre, url in feeds.items():
        try:
            response = requests.get(url, timeout=15)
            response.raise_for_status()
            feed = response.json()
            info[nombre] = {
                "timestamp_feed": (feed.get("header") or {}).get("timestamp"),
                "entidades": len(feed.get("entity", []) or [])
            }
            for entity in feed.get("entity", []) or []:
                update = entity.get("tripUpdate") or {}
                trip = update.get("trip") or {}
                trip_id_feed = str(trip.get("tripId", "") or "")
                vehicle = update.get("vehicle") or {}
                vehicle_id_feed = str(vehicle.get("id", "") or "")
                exacto = trip_id_feed == trip_id_consulta
                mismo_vehiculo = bool(vehicle_id_consulta and vehicle_id_feed == vehicle_id_consulta)
                if not exacto and not mismo_vehiculo:
                    continue
                service_date, date_source = parse_rt_service_date(trip)
                update_ts = update.get("timestamp")
                try:
                    update_ts = int(update_ts) if update_ts is not None else None
                except (TypeError, ValueError):
                    update_ts = None
                fecha_por_timestamp = None
                if update_ts is not None:
                    fecha_por_timestamp = datetime.fromtimestamp(
                        update_ts, ZoneInfo("Europe/Madrid")
                    ).date().isoformat()
                resultados.append({
                    "feed": nombre,
                    "coincide_trip_id": exacto,
                    "coincide_vehicle_id": mismo_vehiculo,
                    "trip_id_feed": trip_id_feed or None,
                    "vehicle_id_feed": vehicle_id_feed or None,
                    "start_date": trip.get("startDate"),
                    "fecha_servicio_interpretada": service_date,
                    "origen_fecha": date_source,
                    "timestamp_update": update_ts,
                    "fecha_timestamp_madrid": fecha_por_timestamp,
                    "fecha_solicitada_coincide": service_date == fecha_consulta or (service_date is None and fecha_por_timestamp == fecha_consulta),
                    "schedule_relationship": trip.get("scheduleRelationship"),
                    "numero_paradas_actualizadas": len(update.get("stopTimeUpdate", []) or []),
                    "paradas": [
                        {
                            "stop_id": stop.get("stopId"),
                            "arrival_delay": (stop.get("arrival") or {}).get("delay"),
                            "departure_delay": (stop.get("departure") or {}).get("delay"),
                            "schedule_relationship": stop.get("scheduleRelationship")
                        }
                        for stop in (update.get("stopTimeUpdate", []) or [])[:12]
                    ]
                })
        except (requests.RequestException, ValueError, TypeError, AttributeError) as exc:
            errores[nombre] = str(exc)

    return jsonify({
        "trip_id_consultado": trip_id_consulta,
        "vehicle_id_consultado": vehicle_id_consulta or None,
        "fecha_consultada": fecha_consulta,
        "coincidencias": resultados,
        "total_coincidencias": len(resultados),
        "feeds": info,
        "errores": errores,
        "nota": "Una coincidencia solo por vehicle_id es orientativa; no demuestra que sea el mismo viaje. Este diagnóstico no declara retrasos."
    })


@app.get("/api/debug")
def debug():
    try:
        with get_gtfs() as zf:
            stops = read_csv(zf, "stops.txt")

            matches = [
                {
                    "stop_id": s.get("stop_id", ""),
                    "stop_name": s.get("stop_name", ""),
                    "stop_code": s.get("stop_code", ""),
                    "parent_station": s.get("parent_station", ""),
                    "location_type": s.get("location_type", ""),
                    "stop_lat": s.get("stop_lat", ""),
                    "stop_lon": s.get("stop_lon", "")
                }
                for s in stops
                if "tarragona" in s.get("stop_name", "").casefold()
                or "sants" in s.get("stop_name", "").casefold()
            ]

            return jsonify({
                "total_estaciones_gtfs": len(stops),
                "coincidencias": matches,
                "total_coincidencias": len(matches),
                "nota": (
                    "La presencia de una estación en el feed "
                    "en tiempo real no confirma por sí sola "
                    "su equivalencia con una estación estática."
                )
            })

    except Exception as exc:
        app.logger.exception("Error en diagnóstico GTFS")
        return jsonify({"error": str(exc)}), 502

@app.get("/api/debug-trips")
def debug_trips():
    try:
        with get_gtfs() as zf:
            target_ids = {"71500", "71801"}
            counts = {"71500": 0, "71801": 0}
            examples = {"71500": [], "71801": []}

            for row in iter_csv(zf, "stop_times.txt"):
                stop_id = row.get("stop_id", "")
                if stop_id in target_ids:
                    counts[stop_id] += 1

                    if len(examples[stop_id]) < 5:
                        examples[stop_id].append({
                            "trip_id": row.get("trip_id", ""),
                            "stop_sequence": row.get("stop_sequence", ""),
                            "arrival_time": row.get("arrival_time", ""),
                            "departure_time": row.get("departure_time", "")
                        })

            return jsonify({
                "paradas_en_stop_times": counts,
                "ejemplos": examples
            })

    except Exception as exc:
        app.logger.exception("Error en diagnóstico de viajes")
        return jsonify({"error": str(exc)}), 502

@app.get("/api/cruce-retrasos")
def cruce_retrasos():
    fecha_text = request.args.get("date", "").strip()
    origen = request.args.get("origin", "Tarragona").strip()
    destino = request.args.get(
        "destination", "Barcelona-Sants"
    ).strip()

    if not fecha_text:
        return jsonify({
            "error": "Indica date (AAAA-MM-DD)."
        }), 400

    try:
        date.fromisoformat(fecha_text)
    except ValueError:
        return jsonify({
            "error": "La fecha debe tener formato AAAA-MM-DD."
        }), 400

    # Obtener el horario teórico usando la lógica existente.
    try:
        with app.test_request_context(
            "/api/trips",
            query_string={
                "origin": origen,
                "destination": destino,
                "date": fecha_text
            }
        ):
            respuesta = trips()

        if isinstance(respuesta, tuple):
            respuesta = respuesta[0]

        horarios = respuesta.get_json()
        if respuesta.status_code != 200:
            return jsonify({
                "error": "No se pudo obtener el horario teórico.",
                "detalle": horarios
            }), respuesta.status_code

        # Consultar el feed oficial en tiempo real.
        url = "https://gtfsrt.renfe.com/trip_updates.json"
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        feed = response.json()

        actualizaciones = []

        for entity in feed.get("entity", []):
            update = entity.get("tripUpdate")
            if not update:
                continue

            trip = update.get("trip", {})
            trip_id = trip.get("tripId", "")

            # Regla provisional: quitar el prefijo 5101J.
            sufijo = (
                trip_id[5:]
                if trip_id.startswith("5101J")
                else trip_id
            )

            for parada in update.get("stopTimeUpdate", []):
                llegada = parada.get("arrival", {})
                salida = parada.get("departure", {})

                retraso_llegada = llegada.get("delay")
                retraso_salida = salida.get("delay")

                actualizaciones.append({
                    "trip_id_tiempo_real": trip_id,
                    "sufijo_candidato": sufijo,
                    "stop_id": parada.get("stopId", ""),
                    "retraso_llegada_segundos": retraso_llegada,
                    "retraso_salida_segundos": retraso_salida,
                    "estado_viaje": trip.get(
                        "scheduleRelationship", ""
                    )
                })

        resultados = []

        for horario in horarios.get("resultados", []):
            trip_id = horario.get("trip_id", "")

            # No se afirma que compartir sufijo confirme el servicio.
            sufijo_horario = (
                trip_id[5:]
                if trip_id.startswith("5102V")
                else trip_id
            )

            candidatos = [
                a for a in actualizaciones
                if a["sufijo_candidato"] == sufijo_horario
            ]

            resultados.append({
                **horario,
                "coincidencia_tiempo_real": (
                    "candidata_por_sufijo" if candidatos
                    else "sin_coincidencia"
                ),
                "coincidencias_candidatas": candidatos
            })

        return jsonify({
            "fecha_horario": fecha_text,
            "origen": origen,
            "destino": destino,
            "fuente_horario": "GTFS oficial de Renfe",
            "fuente_tiempo_real": "Renfe GTFS Realtime",
            "actualizacion_feed": feed.get(
                "header", {}
            ).get("timestamp"),
            "total_horarios": len(resultados),
            "total_con_candidatos": sum(
                1 for r in resultados
                if r["coincidencias_candidatas"]
            ),
            "nota": (
                "Las coincidencias por sufijo son provisionales. "
                "Los retrasos corresponden a paradas del feed en "
                "tiempo real y no se atribuyen automáticamente "
                "al trayecto completo ni a la fecha consultada."
            ),
            "resultados": resultados
        })

    except requests.RequestException:
        app.logger.exception("Error consultando feed en tiempo real")
        return jsonify({
            "error": "No se pudo consultar el feed de Renfe."
        }), 502
    except (ValueError, TypeError, AttributeError):
        app.logger.exception("Error procesando el cruce")
        return jsonify({
            "error": "No se pudieron interpretar los datos del cruce."
        }), 502

@app.get("/api/debug-columns")
def debug_columns():
    try:
        with get_gtfs() as zf:
            with zf.open("stop_times.txt") as f:
                import io
                import csv

                content = io.TextIOWrapper(f, encoding="utf-8-sig")
                reader = csv.DictReader(content)
                return jsonify({
                    "columnas": reader.fieldnames,
                    "primera_fila": next(reader, None)
                })
    except Exception as exc:
        app.logger.exception("Error leyendo columnas GTFS")
        return jsonify({"error": str(exc)}), 502

@app.get("/api/incidencias")
def incidencias():
    url = "https://gtfsrt.renfe.com/alerts.json"

    try:
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        data = response.json()

        incidencias = []

        for entity in data.get("entity", []):
            alert = entity.get("alert", {})
            translations = (
                alert.get("descriptionText", {}).get("translation", [])
            )

            descripcion = next(
                (
                    item.get("text", "")
                    for item in translations
                    if item.get("language") in ("es", "ca")
                ),
                translations[0].get("text", "") if translations else ""
            )

            if not descripcion:
                continue

            incidencias.append({
                "id": entity.get("id", ""),
                "descripcion": descripcion,
                "rutas": [
                    item.get("routeId")
                    for item in alert.get("informedEntity", [])
                    if item.get("routeId")
                ],
                "estaciones": [
                    item.get("stopId")
                    for item in alert.get("informedEntity", [])
                    if item.get("stopId")
                ]
            })

        return jsonify({
            "fuente": "Renfe GTFS Realtime",
            "actualizacion": data.get("header", {}).get("timestamp"),
            "total": len(incidencias),
            "incidencias": incidencias
        })

    except requests.RequestException:
        app.logger.exception("Error conectando con incidencias de Renfe")
        return jsonify({
            "error": "No se pudo conectar con los datos de incidencias de Renfe."
        }), 502
    except (ValueError, TypeError):
        app.logger.exception("Respuesta de incidencias no válida")
        return jsonify({
            "error": "Renfe ha devuelto datos que no se han podido interpretar."
        }), 502

@app.get("/api/retrasos")
def retrasos():
    url = "https://gtfsrt.renfe.com/trip_updates.json"

    try:
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        data = response.json()

        viajes = []

        for entity in data.get("entity", []):
            update = entity.get("tripUpdate")
            if not update:
                continue

            trip = update.get("trip", {})
            retrasos_paradas = []

            for parada in update.get("stopTimeUpdate", []):
                llegada = parada.get("arrival", {})
                salida = parada.get("departure", {})

                retrasos_paradas.append({
                    "estacion_id": parada.get("stopId", ""),
                    "secuencia": parada.get("stopSequence"),
                    "retraso_llegada_segundos": llegada.get("delay"),
                    "retraso_salida_segundos": salida.get("delay"),
                    "estado": parada.get("scheduleRelationship", "")
                })

            

            trip_id = trip.get("tripId", "")

            # Identificador provisional para cruzar con el GTFS estático.
            trip_id_normalizado = (
                trip_id[5:]
                if trip_id.startswith("5101J")
                else trip_id
            )

            viajes.append({
                "id": entity.get("id", ""),
                "trip_id": trip_id,
                "trip_id_normalizado": trip_id_normalizado,
                "route_id": trip.get("routeId", ""),
                "estado": trip.get("scheduleRelationship", ""),
                "actualizacion": update.get("timestamp"),
                "paradas": retrasos_paradas
            })

        return jsonify({
            "fuente": "Renfe GTFS Realtime",
            "actualizacion": data.get("header", {}).get("timestamp"),
            "total_viajes": len(viajes),
            "viajes": viajes[:200]
        })

    except requests.RequestException:
        app.logger.exception("Error consultando actualizaciones de viajes")
        return jsonify({
            "error": "No se pudo conectar con las actualizaciones de Renfe."
        }), 502
    except (ValueError, TypeError):
        app.logger.exception("Respuesta de viajes no válida")
        return jsonify({
            "error": "No se han podido interpretar los datos de Renfe."
        }), 502


        
    except requests.RequestException:
        app.logger.exception("Error consultando actualizaciones de viajes")
        return jsonify({
            "error": "No se pudo conectar con las actualizaciones de Renfe."
        }), 502
    except (ValueError, TypeError):
        app.logger.exception("Respuesta de viajes no válida")
        return jsonify({
            "error": "No se han podido interpretar los datos de Renfe."
        }), 502

@app.get("/api/debug-retrasos")
def debug_retrasos():
    url = "https://gtfsrt.renfe.com/trip_updates.json"

    try:
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        data = response.json()

        paradas = {}
        retrasos_conocidos = 0
        viajes_con_retraso = 0
        viajes_cancelados = 0

        for entity in data.get("entity", []):
            update = entity.get("tripUpdate", {})
            trip = update.get("trip", {})

            if trip.get("scheduleRelationship") == "CANCELED":
                viajes_cancelados += 1

            tiene_retraso = False

            for parada in update.get("stopTimeUpdate", []):
                stop_id = parada.get("stopId", "")
                if not stop_id:
                    continue

                if stop_id not in paradas:
                    paradas[stop_id] = {
                        "actualizaciones": 0,
                        "retrasos_conocidos": 0,
                        "retraso_maximo_segundos": None
                    }

                info = paradas[stop_id]
                info["actualizaciones"] += 1

                for momento in ("arrival", "departure"):
                    retraso = parada.get(momento, {}).get("delay")

                    if retraso is not None:
                        info["retrasos_conocidos"] += 1
                        retrasos_conocidos += 1

                        actual = info["retraso_maximo_segundos"]
                        if actual is None or retraso > actual:
                            info["retraso_maximo_segundos"] = retraso

                        if retraso > 0:
                            tiene_retraso = True

            if tiene_retraso:
                viajes_con_retraso += 1

        return jsonify({
            "fuente": "Renfe GTFS Realtime",
            "total_viajes": len(data.get("entity", [])),
            "paradas_distintas": len(paradas),
            "retrasos_conocidos": retrasos_conocidos,
            "viajes_con_retraso": viajes_con_retraso,
            "viajes_cancelados": viajes_cancelados,
            "paradas": paradas
        })

    except requests.RequestException:
        app.logger.exception("Error consultando diagnóstico")
        return jsonify({"error": "No se pudo conectar con Renfe."}), 502


@app.get("/api/debug-trayecto")
def debug_trayecto():
    url = "https://gtfsrt.renfe.com/trip_updates.json"
    estaciones = {
        "71500": "Tarragona",
        "71801": "Barcelona-Sants",
        "71503": "Tarragona (variante por confirmar)",
        "71802": "Barcelona-Sants (variante por confirmar)"
    }

    try:
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        data = response.json()

        coincidencias = []

        for entity in data.get("entity", []):
            update = entity.get("tripUpdate")
            if not update:
                continue

            trip = update.get("trip", {})
            trip_id = trip.get("tripId", "")

            for parada in update.get("stopTimeUpdate", []):
                stop_id = parada.get("stopId", "")

                if stop_id not in estaciones:
                    continue

                llegada = parada.get("arrival", {})
                salida = parada.get("departure", {})

                coincidencias.append({
                    "estacion": estaciones[stop_id],
                    "stop_id": stop_id,
                    "trip_id_tiempo_real": trip_id,
                    "trip_id_sufijo_candidato": (
                        trip_id[5:]
                        if trip_id.startswith("5101J")
                        else trip_id
                    ),
                    "route_id": trip.get("routeId", ""),
                    "estado_viaje": trip.get("scheduleRelationship", ""),
                    "secuencia_parada": parada.get("stopSequence"),
                    "retraso_llegada_segundos": llegada.get("delay"),
                    "retraso_salida_segundos": salida.get("delay"),
                    "relacion_horario": parada.get("scheduleRelationship", "")
                })

        return jsonify({
            "fuente": "Renfe GTFS Realtime",
            "actualizacion_feed": data.get("header", {}).get("timestamp"),
            "total_coincidencias": len(coincidencias),
            "coincidencias": coincidencias
        })

    except requests.RequestException:
        app.logger.exception("Error consultando trayecto")
        return jsonify({
            "error": "No se pudo conectar con Renfe."
        }), 502

    except (ValueError, TypeError):
        app.logger.exception("Error interpretando trayecto")
        return jsonify({
            "error": "Respuesta de Renfe no válida."
        }), 502

@app.route("/api/capturar", methods=["POST", "OPTIONS"])

def capturar():
    if request.method == "OPTIONS":
        respuesta = app.make_response("")
        respuesta.headers["Access-Control-Allow-Origin"] = "https://hoppscotch.io"
        respuesta.headers["Access-Control-Allow-Methods"] = "POST, OPTIONS"
        respuesta.headers["Access-Control-Allow-Headers"] = "X-Capture-Token, Content-Type"
        return respuesta, 200

    token = request.headers.get("X-Capture-Token", "")

    if not os.environ.get("CAPTURE_TOKEN"):
        return jsonify({"error": "CAPTURE_TOKEN no está configurado"}), 500

    if token != os.environ["CAPTURE_TOKEN"]:
        return jsonify({"error": "No autorizado"}), 401

    supabase_url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    supabase_key = os.environ.get("SUPABASE_KEY", "")

    if not supabase_url or not supabase_key:
        return jsonify({"error": "Falta configurar Supabase"}), 500

    try:
        urls = {
            "alerts": "https://gtfsrt.renfe.com/alerts.json",
            "trip_updates": "https://gtfsrt.renfe.com/trip_updates.json",
            "trip_updates_ld": "https://gtfsrt.renfe.com/trip_updates_LD.json"
        }

        feeds = {}

        for nombre, url in urls.items():
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            feeds[nombre] = response.json()

        contenido = json.dumps(
            feeds,
            sort_keys=True,
            separators=(",", ":")
        )

        huella = hashlib.sha256(
            contenido.encode("utf-8")
        ).hexdigest()

        fila = {
            "captured_at": datetime.now(timezone.utc).isoformat(),
            "feed_timestamp": str(
                feeds["alerts"].get("header", {}).get("timestamp", "")
            ) or None,
            "alerts": feeds["alerts"],
            "trip_updates": feeds["trip_updates"],
            "trip_updates_ld": feeds["trip_updates_ld"],
            "sha256": huella
        }

        respuesta = requests.post(
            f"{supabase_url}/rest/v1/renfe_capturas",
            headers={
                "apikey": supabase_key,
                "Authorization": f"Bearer {supabase_key}",
                "Content-Type": "application/json",
                "Prefer": "return=minimal"
            },
            json=fila,
            timeout=30
        )

        respuesta.raise_for_status()

        return jsonify({
            "status": "ok",
            "mensaje": "Captura de los tres feeds guardada en Supabase",
            "captured_at": fila["captured_at"],
            "sha256": huella
        }), 201

    except requests.RequestException:
        app.logger.exception("Error guardando captura")
        return jsonify({
            "error": "No se pudo descargar Renfe o guardar en Supabase"
        }), 502

    except (ValueError, TypeError):
        app.logger.exception("Error procesando captura")
        return jsonify({
            "error": "Los datos recibidos no son válidos"
        }), 502
@app.route("/panel-captura", methods=["GET", "POST"])
def panel_captura():
    if request.method == "GET":
        return """
        <h2>Rodalies Reclama</h2>
        <h3>Captura de datos de Renfe</h3>
        <form method="POST">
            <label>Token de seguridad:</label><br>
            <input type="password" name="token" required>
            <br><br>
            <button type="submit">Guardar captura</button>
        </form>
        """

    token = request.form.get("token", "")

    if not os.environ.get("CAPTURE_TOKEN") or token != os.environ["CAPTURE_TOKEN"]:
        return "No autorizado. Comprueba el token.", 401

    with app.test_client() as cliente:
        resultado = cliente.post(
            "/api/capturar",
            headers={"X-Capture-Token": token}
        )

    return (
        "<h2>Resultado de la captura</h2><pre>"
        + resultado.get_data(as_text=True)
        + "</pre>"
    ), resultado.status_code
@app.after_request
def añadir_cors(respuesta):
    respuesta.headers["Access-Control-Allow-Origin"] = "https://hoppscotch.io"
    respuesta.headers["Access-Control-Allow-Methods"] = "POST, OPTIONS"
    respuesta.headers["Access-Control-Allow-Headers"] = "X-Capture-Token, Content-Type"
    return respuesta

@app.get("/api/feeds-tiempo-real")
def feeds_tiempo_real():
    fuentes = {
        "cercanias": "https://gtfsrt.renfe.com/trip_updates.json",
        "larga_distancia": "https://gtfsrt.renfe.com/trip_updates_LD.json"
    }

    resultados = {}

    for nombre, url in fuentes.items():
        try:
            response = requests.get(url, timeout=25)
            response.raise_for_status()
            feed = response.json()

            total_viajes = 0
            total_paradas = 0
            total_retrasos = 0
            total_suprimidas = 0
            total_cancelados = 0
            ejemplos = []

            for entity in feed.get("entity", []):
                update = entity.get("tripUpdate")
                if not update:
                    continue

                total_viajes += 1
                trip = update.get("trip", {})

                if trip.get("scheduleRelationship") == "CANCELED":
                    total_cancelados += 1

                for parada in update.get("stopTimeUpdate", []):
                    total_paradas += 1

                    if parada.get("scheduleRelationship") == "SKIPPED":
                        total_suprimidas += 1

                    retraso = parada.get("departure", {}).get("delay")
                    if retraso is None:
                        retraso = parada.get("arrival", {}).get("delay")

                    if retraso is not None and retraso > 0:
                        total_retrasos += 1

                if len(ejemplos) < 5:
                    ejemplos.append({
                        "trip_id": trip.get("tripId", ""),
                        "estado": trip.get("scheduleRelationship", "")
                    })

            resultados[nombre] = {
                "estado": "ok",
                "timestamp_feed": feed.get("header", {}).get("timestamp"),
                "total_viajes": total_viajes,
                "total_paradas": total_paradas,
                "paradas_con_retraso": total_retrasos,
                "paradas_suprimidas": total_suprimidas,
                "viajes_cancelados": total_cancelados,
                "ejemplos": ejemplos
            }

        except requests.RequestException as exc:
            resultados[nombre] = {
                "estado": "error",
                "detalle": str(exc)
            }
        except (ValueError, TypeError) as exc:
            resultados[nombre] = {
                "estado": "error",
                "detalle": str(exc)
            }

    return jsonify({
        "fuente": "Feeds GTFS-RT de Renfe",
        "resultados": resultados
    })


@app.get("/api/trayecto-tiempo-real")
def trayecto_tiempo_real():
    from zoneinfo import ZoneInfo

    origen = request.args.get("origen", "71500")
    destino = request.args.get("destino", "71801")
    fecha_texto = request.args.get("fecha")

    if not fecha_texto:
        fecha_texto = datetime.now(
            ZoneInfo("Europe/Madrid")
        ).date().isoformat()

    try:
        fecha_consulta = date.fromisoformat(fecha_texto)
    except ValueError:
        return jsonify({
            "error": "Fecha no válida. Utiliza AAAA-MM-DD."
        }), 400

    fuentes = {
        "cercanias": "https://gtfsrt.renfe.com/trip_updates.json",
        "larga_distancia": "https://gtfsrt.renfe.com/trip_updates_LD.json"
    }

    sin_incidencias = []
    con_incidencias = []
    errores = {}
    sin_fecha = 0

    def obtener_fecha(trip):
        valor = trip.get("startDate")

        if valor:
            try:
                if len(valor) == 8:
                    return datetime.strptime(
                        valor, "%Y%m%d"
                    ).date()
                return date.fromisoformat(valor)
            except ValueError:
                pass

        trip_id = str(trip.get("tripId", ""))

        try:
            return date.fromisoformat(trip_id[-10:])
        except ValueError:
            return None

    def datos_parada(parada):
        llegada = parada.get("arrival", {})
        salida = parada.get("departure", {})

        retraso = salida.get("delay")
        if retraso is None:
            retraso = llegada.get("delay")

        return {
            "stop_id": parada.get("stopId"),
            "llegada": llegada.get("time"),
            "salida": salida.get("time"),
            "retraso_segundos": retraso,
            "estado": parada.get("scheduleRelationship")
        }

    for nombre, url in fuentes.items():
        try:
            response = requests.get(url, timeout=25)
            response.raise_for_status()
            feed = response.json()

            for entity in feed.get("entity", []):
                update = entity.get("tripUpdate")
                if not update:
                    continue

                trip = update.get("trip", {})
                fecha_tren = obtener_fecha(trip)

                if fecha_tren is None:
                    sin_fecha += 1
                    continue

                if fecha_tren != fecha_consulta:
                    continue

                paradas = update.get("stopTimeUpdate", [])
                ids = [
                    str(p.get("stopId", ""))
                    for p in paradas
                ]

                if origen not in ids or destino not in ids:
                    continue

                i_origen = ids.index(origen)
                i_destino = ids.index(destino)

                if i_origen >= i_destino:
                    continue

                parada_origen = paradas[i_origen]
                parada_destino = paradas[i_destino]
                intermedias = paradas[i_origen + 1:i_destino]

                estado_viaje = trip.get(
                    "scheduleRelationship", "UNKNOWN"
                )

                origen_datos = datos_parada(parada_origen)
                destino_datos = datos_parada(parada_destino)

                suprimidas = [
                    str(p.get("stopId"))
                    for p in paradas[i_origen:i_destino + 1]
                    if p.get("scheduleRelationship") == "SKIPPED"
                ]

                retrasos = [
                    datos_parada(p)["retraso_segundos"]
                    for p in paradas[i_origen:i_destino + 1]
                ]

                hay_retraso = any(
                    isinstance(r, (int, float)) and r > 0
                    for r in retrasos
                )

                motivos = []

                if estado_viaje == "CANCELED":
                    motivos.append("Viaje cancelado")

                if parada_origen.get("scheduleRelationship") == "SKIPPED":
                    motivos.append("Origen suprimido")

                if parada_destino.get("scheduleRelationship") == "SKIPPED":
                    motivos.append("Destino suprimido")

                if any(
                    p.get("scheduleRelationship") == "SKIPPED"
                    for p in intermedias
                ):
                    motivos.append("Parada intermedia suprimida")

                if hay_retraso:
                    motivos.append("Retraso comunicado")

                tren = {
                    "fuente": nombre,
                    "fecha": fecha_tren.isoformat(),
                    "trip_id": trip.get("tripId"),
                    "estado_viaje": estado_viaje,
                    "origen": origen_datos,
                    "destino": destino_datos,
                    "paradas_suprimidas": suprimidas,
                    "incidencias": motivos
                }

                if motivos:
                    con_incidencias.append(tren)
                else:
                    sin_incidencias.append(tren)

        except requests.RequestException as exc:
            errores[nombre] = str(exc)
        except (ValueError, TypeError) as exc:
            errores[nombre] = str(exc)

    return jsonify({
        "trayecto": "Tarragona - Barcelona-Sants",
        "fecha_consultada": fecha_consulta.isoformat(),
        "origen_id": origen,
        "destino_id": destino,
        "trenes_sin_incidencias_detectadas": sin_incidencias,
        "trenes_con_incidencias": con_incidencias,
        "total_sin_incidencias": len(sin_incidencias),
        "total_con_incidencias": len(con_incidencias),
        "registros_sin_fecha_identificable": sin_fecha,
        "errores": errores
    })



@app.route("/api/detector", methods=["GET"])
def detector():
    supabase_url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    supabase_key = os.environ.get("SUPABASE_KEY", "")

    if not supabase_url or not supabase_key:
        return jsonify({"error": "Falta configurar Supabase"}), 500

    requested_date_text = request.args.get("date", "").strip()
    origin = request.args.get("origin", "Tarragona").strip()
    destination = request.args.get("destination", "Barcelona-Sants").strip()
    requested_date = None
    if requested_date_text:
        try:
            requested_date = date.fromisoformat(requested_date_text)
        except ValueError:
            return jsonify({"error": "La fecha debe tener formato AAAA-MM-DD."}), 400

    try:
        respuesta = requests.get(
            f"{supabase_url}/rest/v1/renfe_capturas",
            headers={
                "apikey": supabase_key,
                "Authorization": f"Bearer {supabase_key}"
            },
            params={
                "select": "captured_at,trip_updates,trip_updates_ld",
                "order": "captured_at.desc",
                "limit": "50"
            },
            timeout=30
        )
        respuesta.raise_for_status()
        filas = respuesta.json()
        if not filas:
            return jsonify({"error": "No hay capturas guardadas"}), 404

        fila_elegida = None
        feeds = {}
        for fila in filas:
            cercanias = fila.get("trip_updates") or {}
            larga_distancia = fila.get("trip_updates_ld") or {}
            if cercanias.get("entity") or larga_distancia.get("entity"):
                fila_elegida = fila
                feeds = {
                    "Cercanias": cercanias,
                    "Larga_distancia": larga_distancia
                }
                break

        if fila_elegida is None:
            return jsonify({
                "estado": "sin_datos",
                "mensaje": "Las últimas 50 capturas no contienen actualizaciones",
                "capturas_consultadas": len(filas)
            })

        captura_dt = datetime.fromisoformat(
            fila_elegida["captured_at"].replace("Z", "+00:00")
        )
        captura_local_date = captura_dt.astimezone(
            ZoneInfo("Europe/Madrid")
        ).date()

        calidad_feeds = {}
        retrasos = []
        cancelaciones = {}
        adelantos = []
        anomalias = []
        paradas_suprimidas = []
        total_actualizaciones = 0

        for nombre_feed, datos_feed in feeds.items():
            entidades = datos_feed.get("entity", [])
            timestamp = datos_feed.get("header", {}).get("timestamp")
            edad_minutos = None
            estado_feed = "sin_timestamp"

            if timestamp:
                try:
                    fecha_feed = datetime.fromtimestamp(int(timestamp), tz=timezone.utc)
                    edad_minutos = round((captura_dt - fecha_feed).total_seconds() / 60, 1)
                    if edad_minutos < 0:
                        estado_feed = "timestamp_futuro"
                    elif edad_minutos > 30:
                        estado_feed = "antiguo"
                    else:
                        estado_feed = "reciente"
                except (ValueError, TypeError, OverflowError, OSError):
                    estado_feed = "timestamp_invalido"

            calidad_feeds[nombre_feed] = {
                "timestamp": timestamp,
                "edad_minutos": edad_minutos,
                "estado": estado_feed
            }

            for entidad in entidades:
                actualizacion = entidad.get("tripUpdate") or {}
                if not actualizacion:
                    continue
                total_actualizaciones += 1
                viaje = actualizacion.get("trip") or {}
                relacion = viaje.get("scheduleRelationship", "")
                tren = viaje.get("tripId") or entidad.get("id")
                fecha_servicio, fuente_fecha = parse_rt_service_date(viaje)

                if fecha_servicio is None:
                    estado_fecha = "fecha_servicio_no_identificada"
                elif requested_date and fecha_servicio != requested_date.isoformat():
                    estado_fecha = "fuera_de_fecha_consultada"
                elif fecha_servicio < captura_local_date.isoformat():
                    estado_fecha = "servicio_de_fecha_anterior"
                elif fecha_servicio > captura_local_date.isoformat():
                    estado_fecha = "servicio_de_fecha_futura"
                else:
                    estado_fecha = "fecha_de_servicio_igual_a_fecha_local_de_captura"

                if estado_feed == "antiguo":
                    validacion = "feed_antiguo"
                elif estado_feed != "reciente":
                    validacion = "feed_pendiente_de_validar"
                elif fecha_servicio is None:
                    validacion = "fecha_servicio_no_identificada"
                elif requested_date and fecha_servicio != requested_date.isoformat():
                    validacion = "fuera_de_fecha_consultada"
                elif estado_fecha == "servicio_de_fecha_anterior":
                    validacion = "servicio_de_fecha_anterior"
                elif estado_fecha == "servicio_de_fecha_futura":
                    validacion = "servicio_de_fecha_futura"
                else:
                    validacion = "fecha_identificada_feed_reciente_sin_cruce_gtfs"

                datos_comunes = {
                    "tren": tren,
                    "fuente": nombre_feed,
                    "fecha_servicio": fecha_servicio,
                    "fecha_identificada_por": fuente_fecha,
                    "estado_fecha": estado_fecha,
                    "validacion": validacion
                }

                if relacion == "CANCELED":
                    clave = f"{nombre_feed}_{tren}_{fecha_servicio or 'sin_fecha'}"
                    cancelaciones[clave] = {**datos_comunes, "estado": "Cancelado"}
                    continue

                demora = actualizacion.get("delay")
                if isinstance(demora, (int, float)) and demora > 0:
                    retrasos.append({
                        **datos_comunes,
                        "retraso_segundos": demora,
                        "retraso_minutos": round(demora / 60, 1)
                    })
                elif isinstance(demora, (int, float)) and demora < 0:
                    adelanto_minutos = round(abs(demora) / 60, 1)
                    if abs(demora) > 7200:
                        anomalias.append({
                            **datos_comunes,
                            "valor_minutos": adelanto_minutos,
                            "motivo": "Adelanto superior a 120 minutos; pendiente de verificar"
                        })
                    else:
                        adelantos.append({**datos_comunes, "adelanto_minutos": adelanto_minutos})

                for parada in actualizacion.get("stopTimeUpdate", []) or []:
                    if parada.get("scheduleRelationship") == "SKIPPED":
                        paradas_suprimidas.append({
                            **datos_comunes,
                            "parada": parada.get("stopId", "No indicada"),
                            "estado": "Parada suprimida"
                        })

        cruce_gtfs = {
            "estado": "no_solicitado",
            "nota": "Añade ?date=AAAA-MM-DD para contrastar con el horario teórico oficial."
        }
        if requested_date:
            try:
                horarios = get_gtfs_route_schedules(origin, destination, requested_date)
                cruces = []
                for horario in horarios:
                    coincidencia = match_rt_update_to_schedule(horario, feeds, requested_date)
                    if coincidencia:
                        estado_cruce = (
                            "coincidencia_de_viaje_y_tramo_visible"
                            if coincidencia["origen_y_destino_presentes_en_feed"]
                            else "viaje_identificado_tramo_no_verificable"
                        )
                    else:
                        estado_cruce = "sin_coincidencia_exacta_en_feed"
                    cruces.append({
                        **horario,
                        "estado_cruce": estado_cruce,
                        "actualizacion_tiempo_real": coincidencia
                    })

                cruce_gtfs = {
                    "estado": "completado",
                    "fecha": requested_date.isoformat(),
                    "origen": origin,
                    "destino": destination,
                    "fuente_horario": "GTFS estático oficial de Renfe",
                    "fuente_tiempo_real": "GTFS-RT oficial de Renfe, captura histórica en Supabase",
                    "total_horarios_teoricos": len(horarios),
                    "total_coincidencias_exactas": sum(
                        1 for item in cruces if item["actualizacion_tiempo_real"]
                    ),
                    "resultados": cruces,
                    "nota": (
                        "Solo se considera identidad confirmada cuando coincide el trip_id exacto "
                        "y la fecha de servicio. Una ausencia de actualización no significa que "
                        "el tren circulara puntual. El retraso de llegada solo se atribuye al "
                        "destino si el feed incluye esa parada y su dato de llegada."
                    )
                }
            except (requests.RequestException, ValueError, KeyError, TypeError, zipfile.BadZipFile) as exc:
                app.logger.exception("No se pudo completar el cruce GTFS")
                cruce_gtfs = {
                    "estado": "error",
                    "fecha": requested_date.isoformat(),
                    "detalle": str(exc),
                    "nota": "El detector conserva los resultados GTFS-RT; el cruce estático no se pudo completar."
                }

        return jsonify({
            "estado": "datos_encontrados",
            "captura": fila_elegida["captured_at"],
            "capturas_consultadas": len(filas),
            "calidad_feeds": calidad_feeds,
            "total_actualizaciones": total_actualizaciones,
            "total_retrasos": len(retrasos),
            "retrasos": retrasos,
            "total_cancelaciones": len(cancelaciones),
            "cancelaciones": list(cancelaciones.values()),
            "total_adelantos": len(adelantos),
            "adelantos": adelantos,
            "total_anomalias": len(anomalias),
            "anomalias": anomalias,
            "total_paradas_suprimidas": len(paradas_suprimidas),
            "paradas_suprimidas": paradas_suprimidas,
            "cruce_gtfs": cruce_gtfs
        })

    except requests.RequestException:
        app.logger.exception("Error consultando capturas")
        return jsonify({"error": "No se pudieron consultar los datos"}), 502
    except (ValueError, TypeError, KeyError):
        app.logger.exception("Error procesando datos del detector")
        return jsonify({"error": "Los datos recibidos no son válidos"}), 502

def _ejecutar_captura_automatica(origin, destination, service_date, token):
    """Run the two historical captures outside the HTTP request."""
    global _captura_automatica_en_curso
    try:
        with app.test_request_context(
            "/api/capturar",
            method="POST",
            headers={"X-Capture-Token": token}
        ):
            raw_result = capturar()
        raw_response = app.make_response(raw_result)
        raw_payload = raw_response.get_json(silent=True) or {}
        raw_status = raw_response.status_code

        with app.test_request_context(
            "/api/historico-oficial-trayecto",
            method="POST",
            json={
                "origin": origin,
                "destination": destination,
                "date": service_date
            }
        ):
            official_result = historico_oficial_trayecto()
        official_response = app.make_response(official_result)
        official_payload = official_response.get_json(silent=True) or {}
        official_status = official_response.status_code

        if 200 <= raw_status < 300 and 200 <= official_status < 300:
            app.logger.info(
                "Captura automatica completada: fecha=%s feeds=%s historico=%s",
                service_date, raw_status, official_status
            )
        else:
            app.logger.error(
                "Captura automatica parcial: fecha=%s feeds=%s historico=%s raw=%s oficial=%s",
                service_date, raw_status, official_status, raw_payload, official_payload
            )
    except Exception:
        app.logger.exception("Fallo en la captura automatica en segundo plano")
    finally:
        _captura_automatica_en_curso = False


@app.post("/api/captura-automatica-trayecto")
def captura_automatica_trayecto():
    """Accept an authenticated capture quickly and process it in a worker thread."""
    global _captura_automatica_en_curso
    token = request.headers.get("X-Capture-Token", "")
    configured_token = os.environ.get("CAPTURE_TOKEN", "")
    if not configured_token:
        return jsonify({"error": "CAPTURE_TOKEN no está configurado"}), 500
    if not token or token != configured_token:
        return jsonify({"error": "No autorizado"}), 401

    origin = "Tarragona"
    destination = "Barcelona-Sants"
    service_date = datetime.now(ZoneInfo("Europe/Madrid")).date().isoformat()

    with _captura_automatica_lock:
        if _captura_automatica_en_curso:
            return jsonify({
                "status": "already_running",
                "message": "Ya hay una captura automatica en curso."
            }), 202
        _captura_automatica_en_curso = True
        try:
            worker = threading.Thread(
                target=_ejecutar_captura_automatica,
                args=(origin, destination, service_date, token),
                daemon=True
            )
            worker.start()
        except Exception:
            _captura_automatica_en_curso = False
            app.logger.exception("No se pudo iniciar la captura automatica")
            return jsonify({"error": "No se pudo iniciar la captura"}), 500

    return jsonify({
        "status": "accepted",
        "message": "Captura aceptada; el procesamiento continua en segundo plano.",
        "service_date": service_date,
        "route": {"origin": origin, "destination": destination},
        "note": "La aceptacion no confirma que las capturas ya se hayan guardado."
    }), 202
