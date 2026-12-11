#!/usr/bin/env python3
"""
Import backlog JSON -> GitHub Issues (labels, milestones, issues).

Yêu cầu:
  - Đã cài GitHub CLI `gh` và đăng nhập: `gh auth login`
  - Chạy trong repo đích (hoặc truyền --repo owner/name)

Cách dùng:
  python github-issues-import.py --dry-run
  python github-issues-import.py --apply
  python github-issues-import.py --apply --only M0,M1
  python github-issues-import.py --apply --only BUG-01,EPIC-M2
  python github-issues-import.py --apply --skip-issues   # chỉ tạo label + milestone

Script idempotent: issue đã tồn tại (tiêu đề bắt đầu bằng [ID]) sẽ được bỏ qua.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

DEFAULT_FILE = Path(__file__).with_name("github-issues-backlog.json")

TRANSIENT_MARKERS = ("timeout", "dial tcp", "connection reset", "EOF", "502", "503", "504")


def run(cmd: list[str], check: bool = True, retries: int = 3) -> subprocess.CompletedProcess:
    last: subprocess.CompletedProcess | None = None
    for attempt in range(1, retries + 1):
        proc = subprocess.run(cmd, text=True, capture_output=True)
        if proc.returncode == 0:
            return proc
        last = proc
        stderr = (proc.stderr or "").lower()
        if not any(marker in stderr for marker in TRANSIENT_MARKERS) or attempt == retries:
            break
        wait = 2 * attempt
        print(f"    ! lỗi tạm thời, thử lại sau {wait}s ({attempt}/{retries})")
        time.sleep(wait)
    assert last is not None
    if check:
        raise RuntimeError(
            f"Lệnh thất bại: {' '.join(cmd)}\nSTDOUT:\n{last.stdout}\nSTDERR:\n{last.stderr}"
        )
    return last


def gh_json(args: list[str]) -> object:
    proc = run(["gh", *args])
    return json.loads(proc.stdout) if proc.stdout.strip() else None


def detect_repo(explicit: str | None) -> str:
    if explicit:
        return explicit
    data = gh_json(["repo", "view", "--json", "nameWithOwner"])
    return data["nameWithOwner"]


def ensure_labels(repo: str, labels: list[dict], apply: bool) -> None:
    existing = {
        item["name"]
        for item in (gh_json(["label", "list", "--repo", repo, "--limit", "200", "--json", "name"]) or [])
    }
    for label in labels:
        if label["name"] in existing:
            print(f"  = label tồn tại: {label['name']}")
            continue
        print(f"  + label: {label['name']}")
        if apply:
            run(
                [
                    "gh", "label", "create", label["name"],
                    "--repo", repo,
                    "--color", label["color"].lstrip("#"),
                    "--description", label.get("description", "")[:100],
                ]
            )


def ensure_milestones(repo: str, milestones: list[dict], apply: bool) -> None:
    existing = {
        item["title"]
        for item in (
            gh_json(["api", f"repos/{repo}/milestones?state=all&per_page=100"]) or []
        )
    }
    for ms in milestones:
        if ms["title"] in existing:
            print(f"  = milestone tồn tại: {ms['title']}")
            continue
        print(f"  + milestone: {ms['title']} - {ms.get('description', '')}")
        if apply:
            run(
                [
                    "gh", "api", "-X", "POST", f"repos/{repo}/milestones",
                    "-f", f"title={ms['title']}",
                    "-f", f"description={ms.get('description', '')}",
                ]
            )


def issue_labels(issue: dict) -> list[str]:
    return [
        f"type:{issue['type']}",
        f"area:{issue['area']}",
        f"priority:{issue['priority']}",
        f"size:{issue['size']}",
        f"phase:{issue['milestone']}",
    ]


def build_body(issue: dict) -> str:
    deps = issue.get("dependencies") or []
    epic = issue.get("epic")
    lines: list[str] = []
    lines.append("## Mô tả")
    lines.append(issue["description"])
    lines.append("")
    lines.append("## Phạm vi / Việc cần làm")
    if issue["type"] == "epic":
        lines.append("- [ ] Theo dõi toàn bộ issue con của epic này")
        lines.append(f"- [ ] Tổng hợp deliverable của milestone `{issue['milestone']}`")
    else:
        lines.append(f"- [ ] Triển khai theo mô tả ở trên")
        lines.append(f"- [ ] Cập nhật tài liệu/test liên quan")
    lines.append("")
    lines.append("## Tiêu chí chấp nhận")
    for item in issue.get("acceptance", []):
        lines.append(f"- [ ] {item}")
    lines.append("")
    if epic:
        lines.append("## Epic")
        lines.append(f"- {epic}")
        lines.append("")
    if deps:
        lines.append("## Phụ thuộc")
        for dep in deps:
            lines.append(f"- {dep}")
        lines.append("")
    lines.append("## Ước lượng")
    lines.append(f"- {issue['estimate_days']} ngày • size `{issue['size']}` • priority `{issue['priority']}`")
    lines.append("")
    lines.append("## Tham chiếu")
    lines.append("- Kế hoạch: `rebuild-upgrade-fix-plan.vi.md`")
    lines.append(f"- Milestone: `{issue['milestone']}`")
    return "\n".join(lines)


def fetch_existing_titles(repo: str) -> set[str]:
    """Lấy toàn bộ tiêu đề issue hiện có một lần (nhanh hơn search từng issue)."""
    titles: set[str] = set()
    page = 1
    while True:
        batch = gh_json(
            ["api", f"repos/{repo}/issues?state=all&per_page=100&page={page}"]
        ) or []
        if not batch:
            break
        titles.update(str(item.get("title", "")).strip().lower() for item in batch)
        if len(batch) < 100:
            break
        page += 1
    return titles


def issue_exists(titles: set[str], issue_id: str) -> bool:
    """Issue đã tồn tại nếu tiêu đề bắt đầu bằng [ID] (không phân biệt hoa thường)."""
    prefix = f"[{issue_id.lower()}]"
    return any(title.startswith(prefix) for title in titles)


def create_issue(repo: str, issue: dict, apply: bool) -> None:
    iid = issue["id"]
    title = f"[{iid}] {issue['title']}"
    labels = issue_labels(issue)
    print(f"  + issue {title}  ({', '.join(labels)})")
    if not apply:
        return
    args = [
        "gh", "issue", "create",
        "--repo", repo,
        "--title", title,
        "--body", build_body(issue),
        "--milestone", issue["milestone"],
    ]
    for label in labels:
        args += ["--label", label]
    run(args)


def main() -> int:
    parser = argparse.ArgumentParser(description="Import backlog JSON thành GitHub Issues")
    parser.add_argument("--file", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--repo", help="owner/name (mặc định lấy từ gh repo view)")
    parser.add_argument("--apply", action="store_true", help="Thực thi thật (mặc định dry-run)")
    parser.add_argument("--dry-run", action="store_true", help="Chỉ in kế hoạch (mặc định)")
    parser.add_argument("--only", help="Lọc theo milestone hoặc ID, ví dụ: M0,M1,BUG-01")
    parser.add_argument("--skip-labels", action="store_true")
    parser.add_argument("--skip-milestones", action="store_true")
    parser.add_argument("--skip-issues", action="store_true")
    parser.add_argument("--include-p3", action="store_true", help="Bao gồm cả priority P3")
    args = parser.parse_args()

    apply = args.apply and not args.dry_run
    payload = json.loads(args.file.read_text(encoding="utf-8"))
    repo = detect_repo(args.repo)
    print(f"Repo: {repo} | mode: {'APPLY' if apply else 'DRY-RUN'}")

    only = {item.strip().lower() for item in args.only.split(",")} if args.only else None

    def selected(issue: dict) -> bool:
        if only:
            return issue["id"].lower() in only or issue["milestone"].lower() in only
        if not args.include_p3 and issue["priority"] == "P3":
            return False
        return True

    issues = [issue for issue in payload["issues"] if selected(issue)]
    # Sắp xếp: epic trước, rồi theo milestone, rồi ID
    issues.sort(key=lambda i: (i["type"] != "epic", i["milestone"], i["id"]))
    print(f"Sẽ xử lý {len(issues)} issue.")

    if not args.skip_labels:
        print("\n[1/3] Labels")
        ensure_labels(repo, payload["labels"], apply)

    if not args.skip_milestones:
        print("\n[2/3] Milestones")
        ensure_milestones(repo, payload["milestones"], apply)

    if args.skip_issues:
        print("\n[3/3] Bỏ qua issues theo --skip-issues")
        return 0

    print("\n[3/3] Issues")
    created = skipped = 0
    failures: list[str] = []
    existing: set[str] = set()
    if apply:
        print("  Đang lấy danh sách issue hiện có...")
        existing = fetch_existing_titles(repo)
    else:
        print("  (dry-run: không kiểm tra issue đã tồn tại để chạy nhanh)")
    for issue in issues:
        if apply and issue_exists(existing, issue["id"]):
            print(f"  = tồn tại: [{issue['id']}]")
            skipped += 1
            continue
        try:
            create_issue(repo, issue, apply)
            created += 1
        except RuntimeError as exc:
            failures.append(issue["id"])
            print(f"  ! lỗi tạo [{issue['id']}]: {str(exc).splitlines()[0]}")

    print(f"\nXong: tạo mới {created}, bỏ qua {skipped}, lỗi {len(failures)}.")
    if failures:
        print("Issue lỗi (chạy lại script để tạo tiếp): " + ", ".join(failures))
    if not apply:
        print("Đây là dry-run. Thêm --apply để tạo thật.")
    return 1 if failures else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
