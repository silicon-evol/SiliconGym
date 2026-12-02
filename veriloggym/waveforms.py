"""Read a bounded VCD and expose only explicit signals and a tick window."""
from __future__ import annotations

import re


class WaveformError(ValueError):
    pass


def vcd_window(data, signals, start, end):
    if start > end:
        raise WaveformError("invalid waveform time window")
    text = data.decode("ascii")
    header, separator, body = text.partition("$enddefinitions $end")
    if not separator:
        raise WaveformError("missing VCD definitions")
    timescale = re.search(r"\$timescale\s+([0-9]+)\s*([a-z]+)\s+\$end", header)
    if not timescale or timescale.group(1) not in {"1", "10", "100"} or timescale.group(2) not in {"s", "ms", "us", "ns", "ps", "fs"}:
        raise WaveformError("unsupported or missing VCD timescale")
    scope, declarations = [], {}
    for statement in re.findall(r"\$(?:scope|upscope|var)\b.*?\$end", header, re.S):
        fields = statement.split()
        if fields[0] == "$scope":
            scope.append(fields[2])
        elif fields[0] == "$upscope":
            if not scope:
                raise WaveformError("unbalanced VCD scope")
            scope.pop()
        elif fields[0] == "$var":
            name = ".".join([*scope, fields[4]])
            if name in signals:
                if name in declarations or fields[1] not in {"wire", "reg", "integer", "logic"}:
                    raise WaveformError("ambiguous or unsupported selected VCD signal")
                width = int(fields[2])
                if not 1 <= width <= 4096:
                    raise WaveformError("VCD signal width exceeds bound")
                declarations[name] = (fields[3], width)
    if set(declarations) != set(signals):
        raise WaveformError("requested waveform signals were not generated")
    output = [f"$timescale {timescale.group(1)}{timescale.group(2)} $end", "$scope module public $end"]
    ids = {}
    selected = []
    for index, name in enumerate(signals):
        code, width = declarations[name]
        symbol = f"s{index}"
        ids.setdefault(code, []).append((symbol, width))
        selected.append({"source_signal": name, "published_signal": f"public.signal_{index}", "width": width})
        output.append(f"$var wire {width} {symbol} signal_{index} $end")
    output += ["$upscope $end", "$enddefinitions $end"]
    values, current, last, opened, transitions = {}, 0, -1, False, 0

    def open_window():
        nonlocal opened
        if not opened:
            output.append(f"#{start}")
            for code, mappings in ids.items():
                value = values.get(code, "x")
                for symbol, width in mappings:
                    output.append(value + symbol if width == 1 else f"b{value} {symbol}")
            opened = True

    for raw in body.splitlines():
        line = raw.strip()
        if not line or line.startswith("$"):
            continue
        if line.startswith("#"):
            stamp = int(line[1:])
            if stamp < last:
                raise WaveformError("non-monotonic VCD time")
            last, current = stamp, stamp
            if current >= start:
                open_window()
            if current > end:
                break
            if current > start:
                output.append(f"#{current}")
            continue
        if line[0] in "01xXzZ":
            value, code = line[0].lower(), line[1:]
        elif line[0] in "bB":
            fields = line[1:].split()
            if len(fields) != 2:
                raise WaveformError("malformed VCD vector")
            value, code = fields[0].lower(), fields[1]
        else:
            continue
        if code not in ids:
            continue
        if not re.fullmatch("[01xz]+", value):
            raise WaveformError("invalid VCD value")
        values[code] = value
        if start <= current <= end:
            open_window()
            for symbol, width in ids[code]:
                output.append(value + symbol if width == 1 else f"b{value} {symbol}")
            transitions += 1
    if last < start or not values:
        raise WaveformError("requested VCD window has no recorded signal values")
    open_window()
    return ("\n".join(output) + "\n").encode(), {
        "format": "vcd", "timescale": timescale.group(1) + timescale.group(2),
        "start_tick": start, "end_tick": min(end, last), "signals": selected,
        "value_changes": transitions, "projection": "explicit-signal-window",
    }
