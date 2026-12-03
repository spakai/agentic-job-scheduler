#!/usr/bin/env python3
import re
import sys
from datetime import datetime, timezone
from pathlib import Path


def read_value(path, pattern):
    match = re.search(pattern, path.read_text(), re.MULTILINE)
    if not match:
        raise SystemExit(f"Cannot read {pattern!r} from {path}")
    return match.group(1)


def adaptive_points(path, started_ms):
    points = [(0.0, 1)]
    pattern = re.compile(
        r"windowEpochMillis=(\d+).*limitAfter=(\d+)"
    )
    for line in path.read_text().splitlines():
        match = pattern.search(line)
        if match:
            points.append((
                max(0.0, (int(match.group(1)) - started_ms) / 1000.0),
                int(match.group(2)),
            ))
    return points


def svg_header(width, height, title, subtitle):
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        "<style>",
        ".title{font:700 34px sans-serif;fill:#17356b}",
        ".subtitle{font:18px sans-serif;fill:#35547c}",
        ".heading{font:700 19px sans-serif;fill:#1f3b66}",
        ".label{font:700 15px sans-serif;fill:#233b63}",
        ".text{font:14px sans-serif;fill:#334155}",
        ".small{font:12px sans-serif;fill:#475569}",
        ".axis{stroke:#64748b;stroke-width:1.5}",
        ".grid{stroke:#dbe5f1;stroke-width:1}",
        "</style>",
        f'<rect width="{width}" height="{height}" fill="#f8fbff"/>',
        f'<text x="70" y="55" class="title">{title}</text>',
        f'<text x="70" y="84" class="subtitle">{subtitle}</text>',
    ]


def measured_timeline(evidence_dir, output):
    summary = evidence_dir / "PERF20000-summary.txt"
    environment = evidence_dir / "PERF20000-environment.txt"
    pod_a_log = evidence_dir / "PERF20000-main-pod-a.log"
    pod_b_log = evidence_dir / "PERF20000-main-pod-b.log"

    queue_ms = int(read_value(summary, r"Queue drain: (\d+) ms"))
    end_to_end_ms = int(read_value(summary, r"End to end: (\d+) ms"))
    admitted = int(read_value(summary, r"Accepted records: (\d+)"))
    direct_seconds = (end_to_end_ms - queue_ms) / 1000.0
    completed_seconds = end_to_end_ms / 1000.0
    started_text = read_value(environment, r"Started UTC: (.+)")
    started_ms = int(datetime.fromisoformat(
        started_text.replace("Z", "+00:00")
    ).timestamp() * 1000)
    pod_a = adaptive_points(pod_a_log, started_ms)
    pod_b = adaptive_points(pod_b_log, started_ms)

    width, height = 1600, 940
    left, right = 120, 1530
    chart_width = right - left
    max_seconds = completed_seconds * 1.04

    def x(seconds):
        return left + seconds / max_seconds * chart_width

    def limit_y(value):
        return 785 - value / 20.0 * 360

    svg = svg_header(
        width,
        height,
        "Recorded PERF20000 producer and consumer timeline",
        "Measured direct-Kafka-only P03 evidence; HTTP combined load is planned, not included here",
    )
    svg.extend([
        '<rect x="70" y="105" width="1460" height="235" rx="18" '
        'fill="#eef7ff" stroke="#86b7e6" stroke-width="2"/>',
        '<text x="95" y="140" class="heading">Direct-Kafka producer</text>',
        f'<rect x="{x(0):.1f}" y="175" width="{x(direct_seconds)-x(0):.1f}" '
        'height="52" rx="10" fill="#4c91d7" stroke="#24659d" stroke-width="2"/>',
        f'<text x="{x(direct_seconds/2):.1f}" y="207" text-anchor="middle" '
        f'class="label" fill="#ffffff">{admitted:,} acknowledged in '
        f'{direct_seconds:.1f} s</text>',
        f'<line x1="{x(direct_seconds):.1f}" y1="160" '
        f'x2="{x(direct_seconds):.1f}" y2="280" stroke="#d97706" '
        'stroke-width="3" stroke-dasharray="8 6"/>',
        f'<text x="{x(direct_seconds)+10:.1f}" y="171" class="text">'
        'Main workers start</text>',
        '<text x="95" y="267" class="text">Workers are stopped during this phase; '
        'queue-drain timing starts at the dashed line.</text>',
        '<text x="95" y="305" class="small">Rate shown is calculated from the '
        'admitted count and observed admission interval.</text>',
        '<rect x="70" y="365" width="1460" height="505" rx="18" '
        'fill="#f8fbff" stroke="#a9bcd0" stroke-width="2"/>',
        '<text x="95" y="400" class="heading">Main consumers: adaptive concurrency '
        'limits and recorded settlement</text>',
    ])

    for value in range(0, 21, 5):
        y = limit_y(value)
        svg.append(
            f'<line x1="{left}" y1="{y:.1f}" x2="{right}" y2="{y:.1f}" class="grid"/>'
        )
        svg.append(
            f'<text x="{left-15}" y="{y+5:.1f}" text-anchor="end" class="small">{value}</text>'
        )
    for tick in range(0, 701, 100):
        if tick > completed_seconds:
            continue
        tick_x = x(tick)
        svg.extend([
            f'<line x1="{tick_x:.1f}" y1="425" x2="{tick_x:.1f}" y2="785" class="grid"/>',
            f'<text x="{tick_x:.1f}" y="815" text-anchor="middle" class="small">'
            f'{tick} s</text>',
        ])
    svg.append(
        f'<line x1="{left}" y1="785" x2="{right}" y2="785" class="axis"/>'
    )

    colors = [("#1677c8", "Pod A limit"), ("#0f9d78", "Pod B limit")]
    for points, (color, label) in zip([pod_a, pod_b], colors):
        visible = [(min(t, completed_seconds), value) for t, value in points
                   if t <= completed_seconds]
        if visible[-1][0] < completed_seconds:
            visible.append((completed_seconds, visible[-1][1]))
        path = " ".join(
            f'{"M" if index == 0 else "L"} {x(t):.1f} {limit_y(value):.1f}'
            for index, (t, value) in enumerate(visible)
        )
        svg.append(
            f'<path d="{path}" fill="none" stroke="{color}" stroke-width="4" '
            'stroke-linejoin="round" stroke-linecap="round"/>'
        )
        svg.append(
            f'<circle cx="{x(completed_seconds):.1f}" '
            f'cy="{limit_y(visible[-1][1]):.1f}" r="6" fill="{color}"/>'
        )
        legend_y = 435 + colors.index((color, label)) * 27
        svg.extend([
            f'<line x1="1250" y1="{legend_y}" x2="1290" y2="{legend_y}" '
            f'stroke="{color}" stroke-width="4"/>',
            f'<text x="1300" y="{legend_y+5}" class="text">{label} '
            f'(initial 1, observed peak 18)</text>',
        ])

    svg.extend([
        f'<line x1="{x(completed_seconds):.1f}" y1="425" '
        f'x2="{x(completed_seconds):.1f}" y2="785" stroke="#7c3aed" '
        'stroke-width="3" stroke-dasharray="8 6"/>',
        f'<text x="{x(completed_seconds)-10:.1f}" y="850" text-anchor="end" '
        f'class="label" fill="#6d28d9">40,000 jobs are not represented: this '
        'completed 20,000 direct jobs at zero lag</text>',
        '<text x="70" y="905" class="small">Source: PERF20000 summary, environment, '
        'pod adaptive-window logs, and Kafka consumer-group offsets. '
        'A completed 50/100/200 TPS HTTP matrix is not yet available.</text>',
        "</svg>",
    ])
    output.write_text("\n".join(svg))


def planned_http_timeline(output):
    width, height = 1600, 900
    left, right = 130, 1510
    max_seconds = 650.0
    direct_done = 174.0

    def x(seconds):
        return left + seconds / max_seconds * (right - left)

    svg = svg_header(
        width,
        height,
        "Planned direct preload and concurrent HTTP admission timeline",
        "Scheduled phases and ideal HTTP durations; not measured performance evidence",
    )
    svg.extend([
        '<rect x="70" y="110" width="1460" height="210" rx="18" '
        'fill="#edf7ff" stroke="#75aee4" stroke-width="2"/>',
        '<text x="95" y="148" class="heading">Step 1 — direct-Kafka preload</text>',
        f'<rect x="{x(0):.1f}" y="180" width="{x(direct_done)-x(0):.1f}" '
        'height="56" rx="10" fill="#4c91d7"/>',
        f'<text x="{x(direct_done/2):.1f}" y="214" text-anchor="middle" '
        'class="label" fill="#ffffff">20,000 direct records (174 s precedent)</text>',
        f'<line x1="{x(direct_done):.1f}" y1="165" x2="{x(direct_done):.1f}" '
        'y2="285" stroke="#d97706" stroke-width="4" stroke-dasharray="8 6"/>',
        f'<text x="{x(direct_done)+10:.1f}" y="174" class="text">'
        'Start Pod A and Pod B; initial concurrency 1 each</text>',
        '<text x="95" y="275" class="text">Workers remain stopped until this '
        'acknowledged direct preload is complete.</text>',
        '<rect x="70" y="350" width="1460" height="390" rx="18" '
        'fill="#fafcff" stroke="#a9bcd0" stroke-width="2"/>',
        '<text x="95" y="388" class="heading">Steps 2 and 3 — consumers drain '
        'while HTTP adds 20,000 jobs</text>',
    ])

    for tick in range(0, 651, 100):
        tick_x = x(tick)
        svg.extend([
            f'<line x1="{tick_x:.1f}" y1="420" x2="{tick_x:.1f}" y2="690" class="grid"/>',
            f'<text x="{tick_x:.1f}" y="720" text-anchor="middle" class="small">'
            f'{tick} s</text>',
        ])

    rates = [
        (50, 400.0, "#8b5cf6", "50 TPS — ideal HTTP duration 400 s"),
        (100, 200.0, "#0f9d78", "100 TPS — ideal HTTP duration 200 s"),
        (200, 100.0, "#e07824", "200 TPS — ideal HTTP duration 100 s"),
    ]
    for index, (_, duration, color, label) in enumerate(rates):
        y = 445 + index * 78
        svg.extend([
            f'<text x="95" y="{y+27}" class="label">{label}</text>',
            f'<rect x="{x(direct_done):.1f}" y="{y}" '
            f'width="{x(direct_done+duration)-x(direct_done):.1f}" height="42" '
            f'rx="9" fill="{color}" opacity="0.88"/>',
            f'<line x1="{x(direct_done):.1f}" y1="{y}" x2="{x(direct_done):.1f}" '
            f'y2="{y+42}" stroke="#17356b" stroke-width="2"/>',
        ])

    svg.extend([
        f'<line x1="{x(direct_done):.1f}" y1="660" x2="{right}" y2="660" '
        'stroke="#1677c8" stroke-width="12" stroke-linecap="round"/>',
        f'<text x="{x(direct_done)+20:.1f}" y="646" class="label" fill="#17356b">'
        'Consumer pods active: queue-drain completion time must be measured per run</text>',
        '<rect x="70" y="765" width="1460" height="75" rx="14" '
        'fill="#fff7e6" stroke="#e5a84b" stroke-width="2"/>',
        '<text x="95" y="798" class="heading">Result to capture</text>',
        '<text x="290" y="798" class="text">achieved 202 TPS • p50/p95/p99 ACK '
        'latency • 429/503/timeouts • adaptive limits • peak active • 40,000 '
        'terminal outcomes • lag 0</text>',
        '<text x="95" y="825" class="small">The three HTTP bars use ideal '
        '20,000 / target-TPS duration only. They are a test plan, not claimed '
        'throughput or measured worker completion.</text>',
        "</svg>",
    ])
    output.write_text("\n".join(svg))


if len(sys.argv) != 3:
    raise SystemExit(
        "Usage: generate-performance-timeline-graphs.py EVIDENCE_DIR OUTPUT_DIR"
    )

evidence_dir = Path(sys.argv[1])
output_dir = Path(sys.argv[2])
output_dir.mkdir(parents=True, exist_ok=True)
measured_timeline(
    evidence_dir, output_dir / "performance-recorded-timeline.svg"
)
planned_http_timeline(output_dir / "performance-http-planned-timeline.svg")
