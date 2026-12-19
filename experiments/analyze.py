from __future__ import annotations

import json
import logging
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

log = logging.getLogger(__name__)


def load_summaries(
    out_root: Path,
) -> list[dict]:
    summaries: list[dict] = []
    if not out_root.exists():
        return summaries
    for sub in sorted(out_root.iterdir()):
        if not sub.is_dir():
            continue
        summary_path = sub / "summary.json"
        if not summary_path.exists():
            continue
        try:
            data = json.loads(
                summary_path.read_text(encoding="utf-8")
            )
        except (OSError, json.JSONDecodeError) as exc:
            log.warning(
                "skip %s: %s", summary_path, exc
            )
            continue
        data["_dir"] = str(sub)
        summaries.append(data)
    return summaries


def _fmt(v) -> str:
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:.1f}"
    return str(v)


def build_table(
    summaries: list[dict],
) -> str:
    lines: list[str] = []
    header = (
        "scheme | N | seed | conv | "
        "lookup_ok | rpc_med | iter_med | "
        "lookup_ms_med | store_ok | find_ok | "
        "holder_ok | boot_ok | tun_build | "
        "tun_send | build_ms_med | send_ms_med | "
        "relay_2nd | recovery_ms_med"
    )
    lines.append(header)
    lines.append("-" * len(header))
    for s in summaries:
        conv = s.get("cold_convergence", {})
        la = s.get("lookup_absent", {})
        sf = s.get("store_find", {})
        hf = s.get("holder_failure", {})
        bd = s.get("bootstrap_down", {})
        td = s.get("tunnel_delivery", {})
        rf = s.get("tunnel_relay_failure", {})

        def _med(d: dict, key: str):
            return d.get(key, {}).get("median")

        lines.append(
            " | ".join(
                [
                    str(s.get("scheme")),
                    str(s.get("n_nodes")),
                    str(s.get("seed")),
                    "yes"
                    if conv.get("converged")
                    else "no",
                    f"{la.get('success', 0)}/"
                    f"{la.get('total', 0)}",
                    _fmt(_med(la, "rpc_count")),
                    _fmt(_med(la, "iterations")),
                    _fmt(_med(la, "duration_ms")),
                    f"{sf.get('store_success', 0)}/"
                    f"{sf.get('total', 0)}",
                    f"{sf.get('find_success', 0)}/"
                    f"{sf.get('total', 0)}",
                    f"{hf.get('find_after_failure', 0)}/"
                    f"{hf.get('injections', 0)}",
                    f"{bd.get('success', 0)}/"
                    f"{bd.get('queries', 0)}",
                    f"{td.get('build_success', 0)}/"
                    f"{td.get('total', 0)}",
                    f"{td.get('send_success', 0)}/"
                    f"{td.get('total', 0)}",
                    _fmt(_med(td, "build_ms")),
                    _fmt(_med(td, "send_ms")),
                    f"{rf.get('second_send', 0)}/"
                    f"{rf.get('victim_stopped', 0)}",
                    _fmt(_med(rf, "recovery_ms")),
                ]
            )
        )
    return "\n".join(lines)


def plot_lookup(
    summaries: list[dict], out_dir: Path
) -> None:
    schemes = [s["scheme"] for s in summaries]
    rpc_med = [
        s.get("lookup_absent", {})
        .get("rpc_count", {})
        .get("median", 0)
        for s in summaries
    ]
    dur_med = [
        s.get("lookup_absent", {})
        .get("duration_ms", {})
        .get("median", 0)
        for s in summaries
    ]
    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    axes[0].bar(schemes, rpc_med)
    axes[0].set_title("lookup: median RPC count")
    axes[0].set_ylabel("RPC")
    axes[1].bar(schemes, dur_med)
    axes[1].set_title("lookup: median duration (ms)")
    axes[1].set_ylabel("ms")
    fig.tight_layout()
    fig.savefig(
        out_dir / "lookup_compare.png", dpi=120
    )
    plt.close(fig)


def plot_tunnel(
    summaries: list[dict], out_dir: Path
) -> None:
    schemes = [s["scheme"] for s in summaries]
    build_med = [
        s.get("tunnel_delivery", {})
        .get("build_ms", {})
        .get("median", 0)
        for s in summaries
    ]
    send_med = [
        s.get("tunnel_delivery", {})
        .get("send_ms", {})
        .get("median", 0)
        for s in summaries
    ]
    build_ok = [
        s.get("tunnel_delivery", {}).get(
            "build_success", 0
        )
        / max(
            1,
            s.get("tunnel_delivery", {}).get(
                "total", 1
            ),
        )
        for s in summaries
    ]
    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    axes[0].bar(schemes, build_med, label="build")
    axes[0].bar(
        schemes,
        send_med,
        bottom=build_med,
        label="send",
    )
    axes[0].set_title("tunnel: median build/send (ms)")
    axes[0].legend()
    axes[1].bar(schemes, build_ok)
    axes[1].set_title("tunnel: build success ratio")
    axes[1].set_ylim(0, 1)
    fig.tight_layout()
    fig.savefig(
        out_dir / "tunnel_compare.png", dpi=120
    )
    plt.close(fig)


def plot_tunnel_relay_failure(
    summaries: list[dict], out_dir: Path
) -> None:
    """FIX: график recovery_ms по схемам."""
    schemes = [s["scheme"] for s in summaries]
    recovery = [
        s.get("tunnel_relay_failure", {})
        .get("recovery_ms", {})
        .get("median")
        for s in summaries
    ]
    recovery_plot = [
        r if r is not None else 0 for r in recovery
    ]
    fig, ax = plt.subplots(figsize=(8, 4))
    bars = ax.bar(schemes, recovery_plot)
    for bar, val in zip(bars, recovery):
        if val is None:
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                0,
                "n/a",
                ha="center",
                va="bottom",
                fontsize=8,
            )
    ax.set_title(
        "tunnel relay failure: recovery time (ms, median)"
    )
    ax.set_ylabel("ms")
    fig.tight_layout()
    fig.savefig(
        out_dir / "relay_failure_compare.png",
        dpi=120,
    )
    plt.close(fig)


def plot_find_success(
    summaries: list[dict], out_dir: Path
) -> None:
    schemes = [s["scheme"] for s in summaries]
    find_ratio = [
        s.get("store_find", {}).get(
            "find_success", 0
        )
        / max(
            1,
            s.get("store_find", {}).get(
                "total", 1
            ),
        )
        for s in summaries
    ]
    holder_ratio = [
        s.get("holder_failure", {}).get(
            "find_after_failure", 0
        )
        / max(
            1,
            s.get("holder_failure", {}).get(
                "injections", 1
            ),
        )
        for s in summaries
    ]
    boot_ratio = [
        s.get("bootstrap_down", {}).get(
            "success", 0
        )
        / max(
            1,
            s.get("bootstrap_down", {}).get(
                "queries", 1
            ),
        )
        for s in summaries
    ]
    x = range(len(schemes))
    w = 0.25
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.bar(
        [i - w for i in x],
        find_ratio,
        width=w,
        label="find_value",
    )
    ax.bar(
        list(x),
        holder_ratio,
        width=w,
        label="after holder failure",
    )
    ax.bar(
        [i + w for i in x],
        boot_ratio,
        width=w,
        label="after bootstrap down",
    )
    ax.set_xticks(list(x))
    ax.set_xticklabels(schemes)
    ax.set_ylim(0, 1)
    ax.set_title("success ratios")
    ax.legend()
    fig.tight_layout()
    fig.savefig(
        out_dir / "success_compare.png", dpi=120
    )
    plt.close(fig)


def plot_routing_sizes(
    summaries: list[dict], out_dir: Path
) -> None:
    fig, ax = plt.subplots(figsize=(10, 4))
    for s in summaries:
        sizes = s.get("cold_convergence", {}).get(
            "routing_sizes", []
        )
        ax.plot(
            range(len(sizes)),
            sizes,
            marker="o",
            label=s["scheme"],
        )
    ax.set_xlabel("node index")
    ax.set_ylabel("routing table size")
    ax.set_title("routing table sizes after convergence")
    ax.legend()
    fig.tight_layout()
    fig.savefig(
        out_dir / "routing_sizes.png", dpi=120
    )
    plt.close(fig)


def main() -> int:
    logging.basicConfig(level=logging.WARNING)
    out_root = Path("experiments/out")
    figures_dir = out_root / "figures"
    figures_dir.mkdir(parents=True, exist_ok=True)

    summaries = load_summaries(out_root)
    if not summaries:
        print("no summaries found in", out_root)
        return 1

    table = build_table(summaries)
    print(table)
    (figures_dir / "summary_table.txt").write_text(
        table, encoding="utf-8"
    )
    (figures_dir / "summary_all.json").write_text(
        json.dumps(summaries, indent=2),
        encoding="utf-8",
    )

    plot_lookup(summaries, figures_dir)
    plot_tunnel(summaries, figures_dir)
    plot_tunnel_relay_failure(summaries, figures_dir)
    plot_find_success(summaries, figures_dir)
    plot_routing_sizes(summaries, figures_dir)

    print(
        "figures written to", figures_dir
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())