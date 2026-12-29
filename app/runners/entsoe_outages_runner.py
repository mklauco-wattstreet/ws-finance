#!/usr/bin/env python3
"""ENTSO-E Outages runner (A77 production unit + A80 generation unit unavailability).

Outages are EVENT-based, so this runner deviates from the period-grid runners:

  * Every report is fetched: planned and unplanned, all fuels, active, cancelled
    and withdrawn.
  * Fetch is offset-paginated (ENTSO-E returns max 200 XML docs per ZIP; page
    in steps of 200 until a short/empty page).
  * Both modes ask for the outages that overlap a window (periodStart/periodEnd):
    cron (no args) uses [today-3d, today+2d], backfill uses --start/--end,
    clamped to OUTAGE_BACKFILL_FLOOR.
  * A failed download or an unreadable document fails the run before the
    aggregates are touched: they are never rebuilt from partial data.

Raw docs land losslessly in entsoe_outages (+ entsoe_outage_points). The realized
feature aggregates are then rebuilt in-DB for the same window:
  entsoe_outages_15min  total OUT MW per 15-min MTU (active only, once per unit)
  entsoe_outages_60min  hourly mean (level) / max (peak,count), gated to full hours
"""
from datetime import datetime, timedelta, timezone, date

from psycopg2 import extras

from runners.base_runner import BaseRunner, PRAGUE_TZ
from entsoe.client import EntsoeClient
from entsoe.constants import ACTIVE_OUTAGE_AREAS
from entsoe.outages_parser import parse_document
from entsoe.query import fetch_document, fmt_period

# Nothing before this date is backfilled: planned generation-unit outages (A80 A53)
# are only collected from here on, so older aggregates stay as they were.
OUTAGE_BACKFILL_FLOOR = date(2026, 12, 24)
DOC_TYPE_A77 = "A77"   # production unit (whole plant) unavailability
DOC_TYPE_A80 = "A80"   # generation unit (single block) unavailability
PAGE_SIZE = 200        # ENTSO-E returns at most 200 documents per request
FETCH_TIMEOUT = (10, 120)  # (connect, read) seconds; outage queries are slow

# What we ingest per area, as (documentType, docStatus). No BusinessType filter,
# so planned (A53) and unplanned (A54) both come back.
# docStatus=None  -> ENTSO-E default returns Active (A05) + Cancelled (A09)
# docStatus=A13   -> Withdrawn (NOT returned by default; must be queried explicitly)
# A77 and A80 complement each other: Regulation 543/2013 Art. 15(1)(c)/(d) limits
# A77 to outages not already published per generation unit under A80.
FETCH_SPECS = [
    (DOC_TYPE_A77, None),
    (DOC_TYPE_A77, "A13"),
    (DOC_TYPE_A80, None),
    (DOC_TYPE_A80, "A13"),
]

EVENT_COLUMNS = [
    "doc_mrid", "revision_number", "timeseries_mrid", "doc_type", "business_type",
    "doc_status", "process_type", "created_datetime", "area_id", "country_code",
    "biddingzone_domain", "production_resource_mrid", "production_resource_name",
    "location_name", "psr_type", "power_system_resource_mrid", "power_system_resource_name",
    "nominal_power_mw", "quantity_unit", "curve_type", "unavail_start", "unavail_end",
    "min_available_mw", "max_unavailable_mw", "reason_code", "reason_text",
]
EVENT_CONFLICT = ["doc_mrid", "revision_number", "timeseries_mrid", "country_code"]

POINT_COLUMNS = [
    "doc_mrid", "revision_number", "timeseries_mrid", "area_id", "country_code",
    "point_start", "point_end", "resolution", "position", "available_mw",
]


class OutagesRunner(BaseRunner):
    RUNNER_NAME = "ENTSO-E Outages Runner"
    TABLE_NAME = "entsoe_outages"
    COLUMNS = EVENT_COLUMNS
    CONFLICT_COLUMNS = EVENT_CONFLICT

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.client = None

    # ------------------------------------------------------------------ fetch
    def _fetch(self, bidding_zone, period_start, period_end, doc_type, doc_status=None):
        """Offset-paginated fetch over the outage window; returns XML byte docs.

        Always sends periodStart/periodEnd: they are MANDATORY for A77/A80
        (a request with only PeriodStartUpdate/PeriodEndUpdate gets HTTP 400).
        Raises on any failed request, so a partial answer is never used.
        """
        docs = []
        offset = 0
        while True:
            params = {
                "documentType": doc_type,
                "BiddingZone_Domain": bidding_zone,
                "periodStart": fmt_period(period_start),
                "periodEnd": fmt_period(period_end),
                "offset": str(offset),
            }
            if doc_status:
                params["DocStatus"] = doc_status
            batch = fetch_document(self.client, params, timeout=FETCH_TIMEOUT)
            if not batch:  # "No matching data"
                break
            docs.extend(xml.encode("utf-8") for xml in batch)
            self.logger.debug(f"  offset={offset}: +{len(batch)} docs (total {len(docs)})")
            if len(batch) < PAGE_SIZE:
                break
            offset += PAGE_SIZE
        return docs

    def _fetch_all(self, bidding_zone, period_start, period_end):
        """Every outage document overlapping the window, over all FETCH_SPECS."""
        docs = []
        for doc_type, doc_status in FETCH_SPECS:
            batch = self._fetch(bidding_zone, period_start, period_end, doc_type, doc_status)
            self.logger.info(f"  {doc_type}{('/' + doc_status) if doc_status else ''}: {len(batch)} docs")
            docs.extend(batch)
        return docs

    # ------------------------------------------------------------------ upsert
    def _upsert_points(self, conn, records):
        """Curve points are immutable per (doc,rev,ts,position) -> DO NOTHING."""
        if not records or self.dry_run:
            if self.dry_run and records:
                self.logger.info(f"DRY RUN - would upsert {len(records)} point rows")
            return 0
        cols = ", ".join(POINT_COLUMNS)
        conflict = "doc_mrid, revision_number, timeseries_mrid, position, country_code"
        q = (f"INSERT INTO entsoe_outage_points ({cols}) VALUES %s "
             f"ON CONFLICT ({conflict}) DO NOTHING")
        with conn.cursor() as cur:
            extras.execute_values(cur, q, records, page_size=1000)
            conn.commit()
        return len(records)

    def _store_raw(self, conn, docs, area_id, country_code):
        """Parse docs, dedup by PK, upsert events + points.

        Returns (number of events, doc_mrids of this fetch). Raises when a document
        cannot be parsed, after storing the readable ones, so that the aggregates
        are not rebuilt without it.
        """
        events, points = {}, {}
        failed = 0
        for xb in docs:
            try:
                evs, pts = parse_document(xb, area_id, country_code)
            except Exception as e:
                self.logger.error(f"  parse error: {e}")
                failed += 1
                continue
            for e in evs:
                events[(e["doc_mrid"], e["revision_number"], e["timeseries_mrid"], e["country_code"])] = e
            for p in pts:
                points[(p["doc_mrid"], p["revision_number"], p["timeseries_mrid"], p["position"], p["country_code"])] = p

        ev_rows = [tuple(e[c] for c in EVENT_COLUMNS) for e in events.values()]
        pt_rows = [tuple(p[c] for c in POINT_COLUMNS) for p in points.values()]
        self.bulk_upsert(conn, self.TABLE_NAME, EVENT_COLUMNS, ev_rows, EVENT_CONFLICT)
        self._upsert_points(conn, pt_rows)
        self.logger.info(f"  stored {len(ev_rows)} events, {len(pt_rows)} points")
        if failed:
            raise RuntimeError(f"{failed} of {len(docs)} documents could not be parsed; aggregates not rebuilt")
        return len(ev_rows), sorted({e["doc_mrid"] for e in events.values()})

    # -------------------------------------------------------------- aggregate
    def _aggregate_15min(self, conn, win_start, win_end, area_id, cc, doc_mrids):
        """Rebuild the 15-min totals of the window from the reports in doc_mrids.

        doc_mrids = every report ENTSO-E returned for this window. A stored report
        that is no longer returned was moved to other dates and must not count.
        """
        if self.dry_run:
            return
        sql = """
        INSERT INTO entsoe_outages_15min
          (trade_date, period, time_interval, area_id, country_code, delivery_datetime,
           total_out_mw, planned_out_mw, forced_out_mw, n_units,
           out_lignite_mw, out_hard_coal_mw, out_gas_mw, out_nuclear_mw, out_hydro_mw, out_other_mw)
        SELECT
          (s2.slot AT TIME ZONE 'Europe/Prague')::date,
          -- period counts 15-min slots from local midnight (1..92/96/100, like OTE)
          (extract(epoch FROM s2.slot
             - ((s2.slot AT TIME ZONE 'Europe/Prague')::date::timestamp AT TIME ZONE 'Europe/Prague'))::int / 900 + 1)::smallint,
          to_char(s2.slot AT TIME ZONE 'Europe/Prague','HH24:MI') || '-' ||
          to_char((s2.slot + interval '15 min') AT TIME ZONE 'Europe/Prague','HH24:MI'),
          %(area)s, %(cc)s, s2.slot,
          COALESCE(sum(s2.un), 0),
          COALESCE(sum(s2.un) FILTER (WHERE s2.bt = 'A53'), 0),
          COALESCE(sum(s2.un) FILTER (WHERE s2.bt = 'A54'), 0),
          count(s2.un),
          COALESCE(sum(s2.un) FILTER (WHERE s2.psr = 'B02'), 0),
          COALESCE(sum(s2.un) FILTER (WHERE s2.psr = 'B05'), 0),
          COALESCE(sum(s2.un) FILTER (WHERE s2.psr = 'B04'), 0),
          COALESCE(sum(s2.un) FILTER (WHERE s2.psr = 'B14'), 0),
          COALESCE(sum(s2.un) FILTER (WHERE s2.psr IN ('B10','B11','B12')), 0),
          COALESCE(sum(s2.un) FILTER (WHERE s2.psr IS NULL
                   OR s2.psr NOT IN ('B02','B05','B04','B14','B10','B11','B12')), 0)
        FROM (
          -- one row per slot and unit: overlapping active reports of the same unit
          -- are not added up, the largest one counts
          SELECT DISTINCT ON (s.slot, o.unit)
            s.slot AS slot, o.business_type AS bt, o.psr_type AS psr, o.un AS un
          FROM generate_series(%(start)s::timestamptz,
                               %(end)s::timestamptz - interval '15 min',
                               interval '15 min') AS s(slot)
          LEFT JOIN (
            SELECT COALESCE(l.power_system_resource_mrid, l.production_resource_mrid, l.location_name) AS unit,
                   l.business_type, l.psr_type, l.unavail_start, l.unavail_end, l.created_datetime,
                   GREATEST(l.nominal_power_mw - l.min_available_mw, 0) AS un
            FROM (
              -- latest revision of each report; status and time are checked only
              -- afterwards, because a revision can cancel or move the outage.
              -- A cancellation therefore removes its own report and no other.
              SELECT DISTINCT ON (doc_mrid, timeseries_mrid) *
              FROM entsoe_outages
              WHERE country_code = %(cc)s
                AND doc_mrid = ANY(%(mrids)s::text[])
              ORDER BY doc_mrid, timeseries_mrid, revision_number DESC
            ) l
            WHERE (l.doc_status IS NULL OR l.doc_status = 'A05')
              AND l.nominal_power_mw IS NOT NULL AND l.min_available_mw IS NOT NULL
          ) o
            ON o.unavail_start < s.slot + interval '15 min'
           AND o.unavail_end   > s.slot
          ORDER BY s.slot, o.unit, o.un DESC, o.created_datetime DESC NULLS LAST
        ) s2
        GROUP BY s2.slot
        ON CONFLICT (delivery_datetime, area_id, country_code) DO UPDATE SET
          trade_date = EXCLUDED.trade_date, period = EXCLUDED.period,
          time_interval = EXCLUDED.time_interval,
          total_out_mw = EXCLUDED.total_out_mw, planned_out_mw = EXCLUDED.planned_out_mw,
          forced_out_mw = EXCLUDED.forced_out_mw, n_units = EXCLUDED.n_units,
          out_lignite_mw = EXCLUDED.out_lignite_mw, out_hard_coal_mw = EXCLUDED.out_hard_coal_mw,
          out_gas_mw = EXCLUDED.out_gas_mw, out_nuclear_mw = EXCLUDED.out_nuclear_mw,
          out_hydro_mw = EXCLUDED.out_hydro_mw, out_other_mw = EXCLUDED.out_other_mw,
          updated_at = CURRENT_TIMESTAMP;
        """
        with conn.cursor() as cur:
            cur.execute(sql, {"area": area_id, "cc": cc, "start": win_start, "end": win_end,
                              "mrids": doc_mrids})
            n = cur.rowcount
            conn.commit()
        self.logger.info(f"  aggregated {n} 15-min rows")

    def _aggregate_60min(self, conn, win_start, win_end, area_id, cc):
        if self.dry_run:
            return
        sql = """
        INSERT INTO entsoe_outages_60min
          (trade_date, time_interval, area_id, country_code, delivery_datetime,
           total_out_mw, total_out_mw_max, planned_out_mw, forced_out_mw, n_units_max,
           out_lignite_mw, out_hard_coal_mw, out_gas_mw, out_nuclear_mw, out_hydro_mw, out_other_mw)
        SELECT trade_date,
          to_char(h AT TIME ZONE 'Europe/Prague','HH24:MI') || '-' ||
          to_char((h + interval '1 hour') AT TIME ZONE 'Europe/Prague','HH24:MI'),
          %(area)s, %(cc)s, h,
          avg(total_out_mw), max(total_out_mw), avg(planned_out_mw), avg(forced_out_mw), max(n_units),
          avg(out_lignite_mw), avg(out_hard_coal_mw), avg(out_gas_mw),
          avg(out_nuclear_mw), avg(out_hydro_mw), avg(out_other_mw)
        FROM (
          -- bucket by UTC hour: every Prague offset is a whole hour, and the
          -- repeated 02:00-03:00 on the fall-back day stays two hours
          SELECT trade_date,
                 date_trunc('hour', delivery_datetime) AS h,
                 delivery_datetime, total_out_mw, planned_out_mw, forced_out_mw, n_units,
                 out_lignite_mw, out_hard_coal_mw, out_gas_mw, out_nuclear_mw, out_hydro_mw, out_other_mw
          FROM entsoe_outages_15min
          WHERE country_code = %(cc)s
            AND delivery_datetime >= %(start)s AND delivery_datetime < %(end)s
        ) b
        GROUP BY trade_date, h
        HAVING count(DISTINCT delivery_datetime) = 4
        ON CONFLICT (delivery_datetime, area_id, country_code) DO UPDATE SET
          trade_date = EXCLUDED.trade_date, time_interval = EXCLUDED.time_interval,
          total_out_mw = EXCLUDED.total_out_mw, total_out_mw_max = EXCLUDED.total_out_mw_max,
          planned_out_mw = EXCLUDED.planned_out_mw, forced_out_mw = EXCLUDED.forced_out_mw,
          n_units_max = EXCLUDED.n_units_max,
          out_lignite_mw = EXCLUDED.out_lignite_mw, out_hard_coal_mw = EXCLUDED.out_hard_coal_mw,
          out_gas_mw = EXCLUDED.out_gas_mw, out_nuclear_mw = EXCLUDED.out_nuclear_mw,
          out_hydro_mw = EXCLUDED.out_hydro_mw, out_other_mw = EXCLUDED.out_other_mw,
          updated_at = CURRENT_TIMESTAMP;
        """
        with conn.cursor() as cur:
            cur.execute(sql, {"area": area_id, "cc": cc, "start": win_start, "end": win_end})
            n = cur.rowcount
            conn.commit()
        self.logger.info(f"  aggregated {n} 60-min rows")

    # -------------------------------------------------------------------- run
    @staticmethod
    def _prague_midnight_utc(d: date) -> datetime:
        return datetime.combine(d, datetime.min.time()).replace(tzinfo=PRAGUE_TZ).astimezone(timezone.utc)

    def run(self) -> bool:
        try:
            self.client = EntsoeClient()
        except Exception as e:
            self.logger.error(f"client init failed: {e}")
            return False

        total = 0
        try:
            for area_id, bidding_zone, label, cc in ACTIVE_OUTAGE_AREAS:
                if self.is_backfill:
                    start = self.start_date or OUTAGE_BACKFILL_FLOOR
                    if start < OUTAGE_BACKFILL_FLOOR:
                        self.logger.debug(f"  clamping start {start} -> {OUTAGE_BACKFILL_FLOOR}")
                        start = OUTAGE_BACKFILL_FLOOR
                    end = self.end_date or datetime.now(PRAGUE_TZ).date()
                    win_start = self._prague_midnight_utc(start)
                    win_end = self._prague_midnight_utc(end + timedelta(days=1))
                    self.logger.info(f"{label}: backfill {start} -> {end} (outage window)")
                else:
                    # cron: refetch every outage overlapping [D-3, D+2].
                    # Forward horizon D+2 = decision horizon (D+1) + 1 day margin;
                    # backward 3d catches late revisions/cancellations.
                    today = datetime.now(PRAGUE_TZ).date()
                    win_start = self._prague_midnight_utc(today - timedelta(days=3))
                    win_end = self._prague_midnight_utc(today + timedelta(days=3))
                    self.logger.info(f"{label}: cron outage-window {today - timedelta(days=3)} -> {today + timedelta(days=2)}")

                docs = self._fetch_all(bidding_zone, win_start, win_end)
                self.logger.info(f"{label}: fetched {len(docs)} documents")
                with self.database_connection() as conn:
                    n_events, doc_mrids = self._store_raw(conn, docs, area_id, cc)
                    total += n_events
                    self._aggregate_15min(conn, win_start, win_end, area_id, cc, doc_mrids)
                    self._aggregate_60min(conn, win_start, win_end, area_id, cc)
                self.track_country(cc, len(docs))

            self.logger.info(self.format_summary(total))
            return True
        except Exception as e:
            self.logger.error(f"pipeline failed: {e}")
            if self.debug:
                import traceback
                traceback.print_exc()
            return False


if __name__ == "__main__":
    OutagesRunner.main()
