"""
main.py
-------
Orchestrates the Extract → Transform → Load pipeline.

Run modes
---------
  python main.py                  # process the full mock batch
  python main.py --dry-run        # transform only, skip database writes
  python main.py --record "..."   # process a single log line
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from typing import List

from extract import RawBatch, S3Event, extract
from load import init_db, load
from transform import PipelineState, transform

# ---------------------------------------------------------------------------
# Logging setup (structured, JSON-friendly in production)
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
    stream=sys.stdout,
)
logger = logging.getLogger("etl.main")


# ---------------------------------------------------------------------------
# Pipeline stages
# ---------------------------------------------------------------------------

def run_extract(event: S3Event | None = None) -> RawBatch:
    logger.info("═══ STAGE 1: EXTRACT ═══")
    t0 = time.perf_counter()
    batch = extract(event)
    elapsed = time.perf_counter() - t0
    logger.info("extract | done | records=%d | elapsed=%.3fs", len(batch), elapsed)
    return batch


def run_transform(batch: RawBatch) -> List[PipelineState]:
    logger.info("═══ STAGE 2: TRANSFORM ═══")
    t0 = time.perf_counter()
    results: List[PipelineState] = []

    for idx, raw_text in enumerate(batch.records, start=1):
        logger.info(
            "transform | record %d/%d | text=%.80s",
            idx,
            len(batch),
            raw_text,
        )
        state = transform(raw_text)

        if state.validated_record:
            logger.info(
                "transform | ✓ VALID   | metric=%-30s value=%s ts=%s",
                state.validated_record.metric_name,
                state.validated_record.value,
                state.validated_record.timestamp,
            )
        elif state.dead_letter:
            logger.warning(
                "transform | ✗ DLQ     | retries=%d | reason=%s",
                state.retry_count,
                state.dead_letter_reason,
            )
        else:
            logger.error("transform | ? UNKNOWN state for record %d", idx)

        results.append(state)

    elapsed = time.perf_counter() - t0
    valid  = sum(1 for s in results if s.validated_record)
    dlq    = sum(1 for s in results if s.dead_letter)
    logger.info(
        "transform | done | valid=%d dlq=%d total=%d | elapsed=%.3fs",
        valid, dlq, len(results), elapsed,
    )
    return results


def run_load(states: List[PipelineState], dry_run: bool = False) -> dict:
    logger.info("═══ STAGE 3: LOAD ═══")
    if dry_run:
        valid = sum(1 for s in states if s.validated_record)
        dlq   = sum(1 for s in states if s.dead_letter)
        logger.info("load | DRY-RUN – skipping DB writes | valid=%d dlq=%d", valid, dlq)
        return {"loaded": 0, "dead_lettered": 0, "dry_run": True}

    t0 = time.perf_counter()
    summary = load(states)
    elapsed = time.perf_counter() - t0
    logger.info("load | done | summary=%s | elapsed=%.3fs", summary, elapsed)
    return summary


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Self-Healing Guardrailed ETL Pipeline")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run extract + transform but skip database writes",
    )
    parser.add_argument(
        "--record",
        metavar="TEXT",
        help="Process a single raw log line instead of the full mock batch",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    logger.info("══════════════════════════════════════════")
    logger.info("  Self-Healing Guardrailed ETL Pipeline   ")
    logger.info("══════════════════════════════════════════")

    # 1. Extract ────────────────────────────────────────────────────────────
    batch = run_extract()

    if args.record:
        # Override batch with user-supplied single record
        from extract import RawBatch, S3Event
        batch = RawBatch(
            source_event=S3Event(bucket="cli", key="cli/single"),
            records=[args.record],
        )
        logger.info("main | single-record mode | text=%s", args.record)

    # 2. Transform ──────────────────────────────────────────────────────────
    states = run_transform(batch)

    # 3. Load ───────────────────────────────────────────────────────────────
    if not args.dry_run:
        try:
            init_db()
        except Exception as exc:
            logger.warning(
                "main | DB init failed (%s) – switching to dry-run mode", exc
            )
            args.dry_run = True

    summary = run_load(states, dry_run=args.dry_run)

    # 4. Final report ───────────────────────────────────────────────────────
    total   = len(states)
    valid   = sum(1 for s in states if s.validated_record)
    dlq     = sum(1 for s in states if s.dead_letter)
    skipped = total - valid - dlq     # input-guardrail rejections

    logger.info("══════════════════════════════════════════")
    logger.info("  Pipeline Complete")
    logger.info("  Total records  : %d", total)
    logger.info("  Loaded         : %d", summary.get("loaded", valid))
    logger.info("  Dead-lettered  : %d", summary.get("dead_lettered", dlq))
    logger.info("  Input-rejected : %d", skipped)
    logger.info("══════════════════════════════════════════")

    # Exit 1 if every record failed (useful for K8s Job success/failure signalling)
    return 0 if valid > 0 or args.dry_run else 1


if __name__ == "__main__":
    sys.exit(main())
