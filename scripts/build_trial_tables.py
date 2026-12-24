#!/usr/bin/env python3
"""藥物頁的「Registered Trials for the Predicted Indications」區塊（NZTxGNN，2026-12-24 建；第一個試點站）。

為什麼要有這支（用戶 2026-12-24 決定，四個新區塊的第二個）：
  30 站藥物頁近似重複，重疊藥物裡 84% 的 predicted_indications 逐位元組相同。頁面原本的
  「## Clinical Trial Evidence」是 AI 寫的散文與自由格式表（含 AI 自己寫的 Key Findings，會過期、無法驗證），
  而且常常講的是「最接近的其他適應症」。這個區塊只列「本藥 × 本頁 front matter predicted_indications」的
  已登記試驗，欄位一律照登錄原文（試驗編號、期別、狀態、收案數、起訖日），不寫 AI 的結論。

資料來源：本站證據包 data/bundles/<藥>/drug_bundle.json 的 drug.predicted_indications[].clinical_trials
  （collectors 當初從 ClinicalTrials.gov／ICTRP 收的，欄位 registry、id、title、phase、status、start_date、
  completion_date、enrollment、url）。不重新抓，重用既有資料。
  只收「試驗紀錄本身提到本藥」的（藥名出現在 title 或 brief_summary）——證據包是依「藥名＋病名」查的，
  查詢回來的結果有一部分其實是別的藥的試驗（例 pembrolizumab 的證據包收到 pralsetinib 的第 3 期試驗）。

紀錄：docs/_data/drug_reviews.json 的 action＝section（既有動作），id：nz-ct-<查核日>-<藥>-1。
  沒有合格試驗的頁不加區塊、也不列待查（「沒有登記試驗」是正常狀態，頁面原本的段落已經寫了）。
  gate 會用證據包重算、跟紀錄比對（沒有 data/ 時只比對頁面與紀錄，照本站其他吃資料的檢查的慣例）。

用法：
  python3 scripts/build_trial_tables.py [--dry-run] [--out x.json] [藥 ...]
  python3 scripts/build_trial_tables.py --check    # gate 用
"""
import argparse
import datetime as dt
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import build_mechanism_reviews as M  # noqa: E402  公開頁、front matter、藥名正規化重用（那支不改）

REVIEWS = ROOT / "docs" / "_data" / "drug_reviews.json"
BUNDLES = ROOT / "data" / "bundles"
PREFIX = "nz-ct"
HEADING = "## Registered Trials for the Predicted Indications"
BEFORE = [r"^## Literature Evidence\b", r"^## New Zealand Market Information\b", r"^## Safety Considerations\b",
          r"^## Conclusion and Next Steps\b", r"^## Review Log\b", r"^## Disclaimer\b"]
MAX_ROWS = 12
PHASE_NUM = re.compile(r"EARLY[_ ]PHASE\s*1|PHASE\s*([1-4])", re.I)


def phase_text(raw):
    """登錄原文的期別寫法（PHASE2、「PHASE1, PHASE2」、EARLY_PHASE1、NA、N/A）統一成可讀寫法。"""
    r = (raw or "").strip().upper()
    if not r or r in ("NA", "N/A", "NOT APPLICABLE"):
        return "Not applicable"
    early = bool(re.search(r"EARLY[_ ]PHASE\s*1", r))
    nums = [m.group(1) for m in PHASE_NUM.finditer(r) if m.group(1)]
    if early and not nums:
        return "Early Phase 1"
    if not nums:
        return raw.strip()
    return ("Early " if early else "") + "Phase " + "/".join(dict.fromkeys(nums))


def phase_rank(raw):
    t = phase_text(raw)
    nums = [int(x) for x in re.findall(r"\d", t)]
    if not nums:
        return 9
    return (10 - max(nums)) + (0.5 if t.startswith("Early") else 0)
ID_OK = re.compile(r"^[A-Za-z0-9/._-]{4,40}$")


def load_json(p, default):
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else default


def _indent_of(p, default=1):
    """沿用檔案原本的縮排，整個檔不要因為重寫而全行變動。"""
    try:
        line = p.read_text(encoding="utf-8").split("\n", 2)[1]
    except Exception:
        return default
    n = len(line) - len(line.lstrip(" "))
    return n or default


def dump_json(p, data):
    raw = p.read_text(encoding="utf-8") if p.exists() else ""
    p.write_text(json.dumps(data, ensure_ascii=False, indent=_indent_of(p)) + ("\n" if not raw or raw.endswith("\n") else ""),
                 encoding="utf-8")


def records():
    d = load_json(REVIEWS, {"records": []})
    return d["records"] if isinstance(d, dict) else d


def fm_list(fm, key):
    m = re.search(rf"^{key}:\s*\[(.*)\]\s*$", fm, re.M)
    return [x for x in re.findall(r'"([^"]*)"', m.group(1))] if m else []


def drug_key(inn):
    b = M.norm_base(inn) or inn.lower()
    return b.split()[0] if b.split() else b.lower()


def collect(stem, fm, inn):
    """回傳 [(預測適應症, 試驗 dict)]：只收本頁 front matter 列出的預測適應症、而且試驗紀錄本身提到本藥的。
    讀不到證據包就丟例外（不靜默當成「沒有試驗」）。"""
    f = BUNDLES / stem / "drug_bundle.json"
    if not f.exists():
        raise FileNotFoundError(f"沒有證據包 {f}")
    d = json.loads(f.read_text(encoding="utf-8"))
    by = {(p.get("disease_name") or "").strip().lower(): p for p in d["drug"].get("predicted_indications") or []}
    key = drug_key(inn)
    out, seen = [], set()
    for ind in fm_list(fm, "predicted_indications"):
        pi = by.get(ind.strip().lower())
        if not pi:
            continue
        rows = []
        for c in pi.get("clinical_trials") or []:
            cid = (c.get("id") or "").strip()
            if not cid or not ID_OK.match(cid) or cid in seen:
                continue
            hay = f"{c.get('title','')} {c.get('brief_summary','')}"
            if key and not re.search(re.escape(key), hay, re.I):
                continue  # 證據包依「藥名＋病名」查，回來的結果不一定是本藥的試驗
            rows.append(c)
        rows.sort(key=lambda c: (phase_rank(c.get("phase")), -_enroll(c), c["id"]))
        for c in rows:
            seen.add(c["id"])
            out.append((ind, c))
    out = out[:MAX_ROWS]
    return out


def _enroll(c):
    try:
        return int(str(c.get("enrollment") or 0).strip() or 0)
    except ValueError:
        return 0


def cell(x):
    return M.md_safe(re.sub(r"\s+", " ", str(x))).strip() or "–"


def build_block(name, pairs, accessed, total):
    regs = sorted({(c.get("registry") or "registry") for _i, c in pairs})
    lead = (f"The table lists registered clinical trials that name {name.lower()} and that were found for the predicted "
            f"indications shown on this page. The entries are reproduced from the registry record "
            f"({', '.join(regs)}); registration is not evidence that the drug works for the indication, and nothing in "
            f"this table changes the evidence level or the recommendation on this page.")
    rows = ["| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |",
            "|------|------|------|------|------|------|------|"]
    for ind, c in pairs:
        url = c.get("url") or f"https://clinicaltrials.gov/study/{c['id']}"
        rows.append("| {} | [{}]({}) | {} | {} | {} | {} | {} |".format(
            cell(ind), cell(c["id"]), url, cell(phase_text(c.get("phase"))),
            cell((c.get("status") or "").replace("_", " ").title()), cell(c.get("enrollment") or "–"),
            cell(c.get("start_date") or "–"), cell(c.get("completion_date") or "–")))
    tail = (f"Source: trial registry records collected for this report ({', '.join(regs)}); "
            f"{total} record{'s' if total != 1 else ''} matched the predicted indications on this page"
            + (f", the {len(pairs)} shown above are listed by phase." if total > len(pairs) else ".")
            + f" Checked {accessed}.")
    return f"{HEADING}\n\n{lead}\n\n" + "\n".join(rows) + f"\n\n{tail}\n"


def regen(rec):
    s = rec["sources"][0]
    return build_block(s["drug_name"], [(t["indication"], t["trial"]) for t in s["trials"]], s["accessed"], s["total"])


def gate_errors():
    recs = [r for r in records() if r.get("action") == "section" and r.get("id", "").startswith(PREFIX + "-")
            and r.get("status") not in ("withdrawn", "superseded", "resolved_by_regeneration", "resolved_by_program")]
    errs, stale, dup = [], [], []
    for r in recs:
        try:
            if r["markdown"].strip() != regen(r).strip():
                stale.append(r["id"])
        except Exception:
            stale.append(r["id"])
    have = {r["file"]: r for r in recs}
    pages = list(M.public_pages())
    for p, t, _fm in pages:
        if t.count("\n" + HEADING + "\n") > 1:
            dup.append(p.name)
    if stale:
        errs.append(f"試驗表跟紀錄的來源對不起來（手改過或程式改版）{len(stale)} 筆：{'、'.join(stale[:8])}"
                    "（重跑 scripts/build_trial_tables.py）")
    if dup:
        errs.append(f"同一頁有兩個「{HEADING}」標題 {len(dup)} 頁：{'、'.join(dup[:8])}")
    if not BUNDLES.exists():
        return errs  # 沒有 data/（例如 Pages 建置）就只做頁面與紀錄的一致性檢查，照本站其他吃資料的檢查的慣例
    missing, changed = [], []
    for p, _t, fm in pages:
        stem = p.stem
        try:
            pairs = collect(stem, fm, M.front(fm, "monitor_inn") or M.front(fm, "title") or stem.replace("_", " "))
        except FileNotFoundError:
            continue  # 這一頁沒有證據包（不是漏做），不判定
        ids = [c["id"] for _i, c in pairs]
        rec = have.get(p.name)
        if not ids:
            if rec:
                changed.append(f"{p.name}（證據包已經沒有合格試驗，區塊要撤掉）")
            continue
        if not rec:
            missing.append(p.name)
        elif [t["trial"]["id"] for t in rec["sources"][0]["trials"]] != ids:
            changed.append(p.name)
    if missing:
        errs.append(f"公開藥物頁的預測適應症有登記試驗、卻沒有試驗表 {len(missing)} 頁：{'、'.join(missing[:8])}"
                    "（跑 python3 scripts/build_trial_tables.py 再跑 scripts/apply_drug_reviews.py）")
    if changed:
        errs.append(f"試驗表跟證據包現在的試驗不一致 {len(changed)} 頁：{'、'.join(changed[:8])}"
                    "（重跑 scripts/build_trial_tables.py）")
    return errs


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--out")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--date", default=dt.date.today().isoformat())
    ap.add_argument("drugs", nargs="*")
    a = ap.parse_args(argv)
    if a.check:
        errs = gate_errors()
        for e in errs:
            print("  -", e)
        print(f"試驗表守門：{'✗ ' + str(len(errs)) + ' 項' if errs else '✓'}")
        return 1 if errs else 0
    if not BUNDLES.exists():
        sys.exit(f"沒有 {BUNDLES}，先還原本站 Release 的 data/（bash .claude/restore_from_release_rest.sh）")
    have = {r["file"] for r in records() if r.get("action") == "section" and r.get("id", "").startswith(PREFIX + "-")}
    added, skipped, nopack = [], 0, 0
    pages = [(p, t, fm) for p, t, fm in M.public_pages() if not a.drugs or p.stem in a.drugs]
    for p, text, fm in pages:
        if p.name in have:
            continue
        name = M.front(fm, "title") or p.stem.replace("_", " ")
        inn = M.front(fm, "monitor_inn") or name
        try:
            pairs = collect(p.stem, fm, inn)
        except FileNotFoundError:
            nopack += 1
            continue
        if not pairs:
            skipped += 1
            continue
        total = len(pairs)
        before = next((b for b in BEFORE if re.search(b, text, re.M)), None)
        if not before:
            print(f"  ✗ {p.name}：找不到插入位置", file=sys.stderr)
            continue
        src = {"drug_name": name, "accessed": a.date, "total": total,
               "via": "trial registry records in data/bundles/<drug>/drug_bundle.json (collected by src/nztxgnn/collectors)",
               "trials": [{"indication": i, "trial": c} for i, c in pairs]}
        added.append({
            "id": f"{PREFIX}-{a.date.replace('-', '')}-{p.stem}-1",
            "drug": p.stem, "file": p.name, "action": "section", "before": before,
            "markdown": build_block(name, pairs, a.date, total),
            "summary": f"Registered trials for the predicted indications listed ({total} record{'s' if total != 1 else ''}), quoted from the trial registry entries",
            "finding": ("頁面原本只有 AI 寫的試驗散文與自由格式表；這個區塊只列本頁 front matter 預測適應症對到、"
                        "而且試驗紀錄本身提到本藥的登記試驗，欄位照登錄原文，不寫 AI 的結論。"
                        "模型預測、證據等級與其他正文不動。"),
            "note": ("The table lists registry records for this page's predicted indications; registration is not "
                     "evidence of effect and the evidence level was not changed."),
            "sources": [dict(src, title="ClinicalTrials.gov", url="https://clinicaltrials.gov/")],
            "checked": a.date,
            "method": "scripts/build_trial_tables.py（2026-12-24 建）",
        })
    print(f"公開頁 {len(pages)}；新區塊 {len(added)}；沒有合格試驗 {skipped}；沒有證據包 {nopack}")
    if a.dry_run:
        if a.out:
            Path(a.out).write_text(json.dumps({"added": added}, ensure_ascii=False, indent=1), encoding="utf-8")
        return 0
    d = load_json(REVIEWS, {"records": []})
    (d["records"] if isinstance(d, dict) else d).extend(added)
    dump_json(REVIEWS, d)
    return 0


if __name__ == "__main__":
    sys.exit(main())
