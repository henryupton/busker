from __future__ import annotations

import json
import sys
from pathlib import Path

import click

from busker import __version__, config, landing, topology
from busker.check import check as run_check

BROKER_DIR = click.argument("broker_dir", type=click.Path(exists=True, file_okay=False, path_type=Path))


@click.group()
@click.version_option(__version__)
def main() -> None:
    """Declarative event routing on Amazon EventBridge."""


@main.command()
@BROKER_DIR
@click.option(
    "--registry-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help="Directory of <event>.yml registry entries; enables registry_ref checks.",
)
def check(broker_dir: Path, registry_dir: Path | None) -> None:
    """Validate a broker directory against the schemas and its own cross-references."""
    broker = config.load(broker_dir)
    violations = run_check(broker, registry_dir)
    for line in violations:
        click.echo(line)
    count = sum(len(broker.kind(k)) for k in config.KINDS)
    if violations:
        click.echo(f"{len(violations)} problem(s) in {count} file(s)", err=True)
        sys.exit(1)
    click.echo(f"ok: {count} file(s)", err=True)


@main.command("topology")
@BROKER_DIR
@click.option("--out", required=True, type=click.Path(dir_okay=False, path_type=Path))
@click.option("--env", help="Label shown in the explorer. Defaults to the directory name.")
def topology_cmd(broker_dir: Path, out: Path, env: str | None) -> None:
    """Render a self-contained HTML topology explorer."""
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(topology.render(config.load(broker_dir), env or broker_dir.name))
    click.echo(f"wrote {out}", err=True)


@main.command("landing-tables")
@BROKER_DIR
def landing_tables(broker_dir: Path) -> None:
    """Print the landing tables the bus module expects in landing_targets, as JSON."""
    json.dump(landing.landing_tables(config.load(broker_dir)), sys.stdout, indent=2)
    click.echo()


@main.command("landing-maps")
@BROKER_DIR
def landing_maps(broker_dir: Path) -> None:
    """Print one column-reshape record per landing table, as JSON."""
    json.dump(landing.landing_maps(config.load(broker_dir)), sys.stdout, indent=2)
    click.echo()
