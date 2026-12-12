import argparse
import json
import math
import os
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, urlopen

from matplotlib import colormaps, dates as mdates, rc_context
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure


WELL_GROUPS = {
    "fountain": ("NK-75", "NK-76", "NK-83"),
    "sucker_rod_pump": ("NK-7", "NK-68", "NK-77", "NK-82", "NK-86", "NK-91", "NK-93"),
}
ALL_WELLS = tuple(
    sorted(
        WELL_GROUPS["fountain"] + WELL_GROUPS["sucker_rod_pump"],
        key=lambda well: int(well.split("-")[1]),
    )
)
WELL_COLORS = dict(zip(ALL_WELLS, colormaps["tab10"].colors, strict=True))


@dataclass(frozen=True)
class SensorChart:
    filename: str
    title: str
    y_label: str
    well_type: str
    parameter: str
    unit: str
    statistic: str


SENSOR_CHARTS = (
    SensorChart(
        filename="02_fountain_line_pressure_avg.png",
        title="Фонтанные скважины. Среднесуточное линейное давление",
        y_label="Линейное давление, атм",
        well_type="fountain",
        parameter="line_pressure",
        unit="atm",
        statistic="avg_value",
    ),
    SensorChart(
        filename="03_fountain_tubing_pressure_p95.png",
        title="Фонтанные скважины. Суточный P95 трубного давления",
        y_label="Трубное давление, атм",
        well_type="fountain",
        parameter="tubing_pressure",
        unit="atm",
        statistic="p95_value",
    ),
    SensorChart(
        filename="04_pump_spm_avg.png",
        title="Скважины со штанговыми насосами. Среднесуточная частота качаний",
        y_label="Частота, качаний/мин",
        well_type="sucker_rod_pump",
        parameter="SPM",
        unit="strokes/min",
        statistic="avg_value",
    ),
    SensorChart(
        filename="05_pump_fillage_min.png",
        title="Скважины со штанговыми насосами. Суточный минимум заполнения",
        y_label="Заполнение насоса, %",
        well_type="sucker_rod_pump",
        parameter="pump_fillage",
        unit="%",
        statistic="min_value",
    ),
)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Построить пять графиков по суточной витрине ЛР8",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--clickhouse-url",
        default=os.getenv("CLICKHOUSE_URL", "http://clickhouse-single-node:8123"),
        help="HTTP-адрес ClickHouse",
    )
    parser.add_argument(
        "--start-date", type=date.fromisoformat, default=date(2026, 1, 1), help="первый день включительно"
    )
    parser.add_argument(
        "--end-date", type=date.fromisoformat, default=date(2026, 9, 30), help="последний день включительно"
    )
    parser.add_argument(
        "--output-dir", type=Path, default=Path("plots"), help="каталог для PNG"
    )
    args = parser.parse_args()
    if args.start_date > args.end_date:
        parser.error("--start-date должна быть не позже --end-date")
    return args


def read_mart(url: str, start: date, end: date):
    endpoint = urlsplit(url)
    if endpoint.scheme not in ("http", "https") or not endpoint.hostname:
        raise ValueError("Укажи HTTP-адрес ClickHouse, например http://clickhouse-single-node:8123")

    query = f"""
SELECT day, well_id, well_type, parameter, unit,
       hourly_count, raw_observations, avg_value, p95_value, min_value
FROM data_marts.nk_well_daily_view
WHERE day BETWEEN toDate('{start.isoformat()}') AND toDate('{end.isoformat()}')
ORDER BY day, well_id, parameter
FORMAT JSONEachRow
"""
    headers = {
        "Content-Type": "text/plain; charset=utf-8",
        "X-ClickHouse-User": os.getenv("CLICKHOUSE_USER", "default"),
        "X-ClickHouse-Key": os.getenv("CLICKHOUSE_PASSWORD", ""),
    }
    request_url = urlunsplit(
        (endpoint.scheme, endpoint.netloc, endpoint.path or "/", "readonly=1&wait_end_of_query=1", "")
    )
    request = Request(request_url, data=query.encode("utf-8"), headers=headers, method="POST")

    rows = []
    try:
        with urlopen(request, timeout=60) as response:
            for line in response:
                if line.strip():
                    row = json.loads(line)
                    row["day"] = date.fromisoformat(row["day"])
                    rows.append(row)
    except HTTPError as error:
        details = error.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"ClickHouse вернул HTTP {error.code}. {details}") from error
    except URLError as error:
        raise RuntimeError(f"Не удалось подключиться к ClickHouse. {error.reason}") from error
    return rows


def observations_per_reading(rows):
    totals = defaultdict(lambda: [0, 0])
    for row in rows:
        counts = totals[row["well_id"], row["day"]]
        counts[0] += int(row["raw_observations"])
        counts[1] += int(row["hourly_count"])

    series = defaultdict(dict)
    for (well, day), (observations, hourly_readings) in totals.items():
        if hourly_readings:
            series[well][day] = observations / hourly_readings
    return series


def sensor_series(rows, chart: SensorChart):
    series = defaultdict(dict)
    wells = WELL_GROUPS[chart.well_type]
    for row in rows:
        if (
            row["well_id"] not in wells
            or row["well_type"] != chart.well_type
            or row["parameter"] != chart.parameter
            or row["unit"] != chart.unit
        ):
            continue
        well, day = row["well_id"], row["day"]
        reading = row[chart.statistic]
        value = float(reading) if reading is not None else math.nan
        if not math.isfinite(value):
            continue
        if day in series[well]:
            raise ValueError(f"В витрине несколько значений {chart.parameter} для {well} за {day}")
        series[well][day] = value
    return series


def save_chart(path: Path, title: str, y_label: str, wells, days, series):
    figure = Figure(figsize=(13.5, 6), layout="constrained", facecolor="white")
    FigureCanvasAgg(figure)
    axis = figure.subplots()

    for well in wells:
        points = series.get(well, {})
        axis.plot(
            days,
            [points.get(day, math.nan) for day in days],
            color=WELL_COLORS[well],
            label=well if points else f"{well} (нет данных)",
            linewidth=1.25,
            marker=".",
            markersize=2.5,
        )

    locator = mdates.AutoDateLocator(minticks=3, maxticks=10)
    axis.xaxis.set_major_locator(locator)
    axis.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    axis.set_xlim(mdates.date2num(days[0]) - 0.5, mdates.date2num(days[-1]) + 0.5)
    axis.set_xlabel("Дата, UTC")
    axis.set_ylabel(y_label)
    axis.set_title(f"{days[0]:%d.%m.%Y} - {days[-1]:%d.%m.%Y}", loc="left", fontsize=10)
    figure.suptitle(title, x=0.01, ha="left", fontsize=15, fontweight="semibold")
    axis.grid(axis="y", color="#dce2e8", linewidth=0.7)
    axis.set_axisbelow(True)
    axis.spines[["top", "right"]].set_visible(False)
    axis.legend(loc="upper left", bbox_to_anchor=(1.01, 1.0), frameon=False, title="Скважина")

    with rc_context({"axes.unicode_minus": False}):
        figure.savefig(path, dpi=150)
    present = sum(bool(series.get(well)) for well in wells)
    print(f"{path} | скважины с данными {present}/{len(wells)}")


def main():
    args = parse_args()
    try:
        rows = read_mart(args.clickhouse_url, args.start_date, args.end_date)
        if not rows:
            raise ValueError("В витрине нет записей за выбранный период")

        density = observations_per_reading(rows)
        if not density:
            raise ValueError("В выбранном периоде отсутствуют принятые часовые показания")
        sensor_data = [(chart, sensor_series(rows, chart)) for chart in SENSOR_CHARTS]
        for chart, series in sensor_data:
            if not series:
                raise ValueError(f'В витрине нет данных для графика "{chart.title}"')

        days = [
            args.start_date + timedelta(days=offset)
            for offset in range((args.end_date - args.start_date).days + 1)
        ]
        args.output_dir.mkdir(parents=True, exist_ok=True)
        save_chart(
            args.output_dir / "01_sampling_density.png",
            "Все скважины. Плотность исходных наблюдений",
            "Исходных замеров на одно часовое показание",
            ALL_WELLS,
            days,
            density,
        )
        for chart, series in sensor_data:
            save_chart(
                args.output_dir / chart.filename,
                chart.title,
                chart.y_label,
                WELL_GROUPS[chart.well_type],
                days,
                series,
            )
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        print(f"Ошибка построения графиков. {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
