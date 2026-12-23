"""Keep genuine observations visible when removing market closures."""
from datetime import timedelta


def day_breaks(calendar, observed):
    closed = {}
    for day, status in calendar:
        closed[day] = closed.get(day, True) and status in {"weekend", "holiday"}
    return sorted(d for d, value in closed.items() if value and d not in observed)


def lunch_break(times):
    # DNSE occasionally stamps the last morning trade at 11:30. Keep that bar.
    minutes = {t.hour * 60 + t.minute for t in times}
    start = 691 if 690 in minutes else 690
    if any(start <= m < 780 for m in minutes):
        return []
    return [dict(pattern="hour", bounds=[start / 60, 13])]


def compact_dates(days):
    groups = []
    for d in sorted(set(days)):
        if groups and d == groups[-1][1] + timedelta(days=1):
            groups[-1][1] = d
        else:
            groups.append([d,d])
    return ", ".join(f"{first:%d/%m/%Y}" if first == last else
                     f"{first:%d/%m/%Y} – {last:%d/%m/%Y}" for first,last in groups)
