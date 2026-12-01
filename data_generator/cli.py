"""Command-line interface for the data generator.

Usage (always via uv)::

    uv run python -m data_generator offline --config data_generator/configs/sample.yaml
    uv run python -m data_generator streaming --config data_generator/configs/sample.yaml
    uv run python -m data_generator all --config data_generator/configs/default.yaml

Each subcommand generates the data, writes it through the configured sink, then
prints and saves a data-quality report for verification.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from data_generator.config import GeneratorConfig, as_dict, load_config
from data_generator.offline_generator import OfflineGenerator
from data_generator.quality_report import (
    offline_report,
    render_markdown,
    save_report,
    streaming_report,
)
from data_generator.sinks import build_sink
from data_generator.streaming_generator import StreamingGenerator

_DEFAULT_REPORT_DIR = "generated_data/reports"


def run_offline(config: GeneratorConfig, report_dir: str) -> None:
    """Generate, write and report the offline dataset.

    Args:
        config: The full generator configuration.
        report_dir: Directory to save the JSON quality report into.
    """
    offline = config.offline
    records = OfflineGenerator(offline).generate()
    with build_sink(offline.sink) as sink:
        result = sink.write_offline(records, partition_key="event_date")

    report = offline_report(records, as_dict(offline))
    report["write_result"] = result.__dict__
    save_report(report, Path(report_dir) / "offline_quality_report.json")
    print(f"[offline] wrote {result.record_count} rows to {result.destination}")
    print(render_markdown(report))


def run_streaming(config: GeneratorConfig, report_dir: str) -> None:
    """Generate, write and report the streaming dataset.

    Args:
        config: The full generator configuration.
        report_dir: Directory to save the JSON quality report into.
    """
    streaming = config.streaming
    events = StreamingGenerator(streaming).generate()
    with build_sink(streaming.sink) as sink:
        result = sink.write_stream(events)

    report = streaming_report(events, as_dict(streaming))
    report["write_result"] = result.__dict__
    save_report(report, Path(report_dir) / "streaming_quality_report.json")
    print(f"[streaming] wrote {result.record_count} events to {result.destination}")
    print(render_markdown(report))


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser.

    Returns:
        The configured :class:`argparse.ArgumentParser`.
    """
    parser = argparse.ArgumentParser(
        prog="data_generator", description="Fraud detection data generator."
    )
    parser.add_argument(
        "command",
        choices=["offline", "streaming", "all"],
        help="Which dataset to generate.",
    )
    parser.add_argument(
        "--config",
        required=True,
        help="Path to a YAML generator configuration.",
    )
    parser.add_argument(
        "--report-dir",
        default=_DEFAULT_REPORT_DIR,
        help=f"Directory for JSON quality reports (default: {_DEFAULT_REPORT_DIR}).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint.

    Args:
        argv: Optional argument list (defaults to ``sys.argv``).

    Returns:
        Process exit code (0 on success).
    """
    args = build_parser().parse_args(argv)
    config = load_config(args.config)

    if args.command in {"offline", "all"}:
        run_offline(config, args.report_dir)
    if args.command in {"streaming", "all"}:
        run_streaming(config, args.report_dir)
    return 0
