#!/usr/bin/env python3
"""藥物頁的「Pharmacokinetics」區塊（NZTxGNN，2026-12-24 建；第一個試點站）。

為什麼要有這支（用戶 2026-12-24 決定，四個新區塊的第一個）：
  30 站藥物頁近似重複（英文 10 站重疊 28–60%，重疊藥物裡 84% 的 predicted_indications 逐位元組相同），
  首頁與多數藥物頁至今沒有被 Google 收錄。藥物動力學（吸收、分布、代謝、排除）是藥物本身的藥理事實、
  不是模型預測，每個藥都不一樣，所以照既有的查核機制補成一個新區塊。

資料來源（跟作用機轉同一套，理由見 CLAUDE.md「作用機轉段的資料來源與查核機制」）：
  美國 FDA 核准仿單的「12.3 Pharmacokinetics」段（openFDA drug label），連結到 NLM DailyMed 同一份 SPL setid。
  只用單一成分、主成分名（去鹽類；酯類要相同）跟本頁相同的處方藥仿單——名稱比對、仿單挑選規則一律
  重用 scripts/build_mechanism_reviews.py 的函式（那支一個字都不改），所以兩個區塊引用的是同一份仿單規則。
  複方仿單不用（12.3 講的是複方的藥動學，不能當本藥的）。
  節錄照原文（拿掉「[see …]」交互參照與段落編號），依仿單自己的小標分成 Absorption／Distribution／
  Metabolism／Excretion 四格；沒有小標時整段節錄 2～4 句。不自己寫藥動學、不改寫原文。

紀錄：docs/_data/drug_reviews.json 的 action＝section（既有的動作，見 scripts/apply_drug_reviews.py），
  id：nz-pk-<查核日>-<藥>-1，before＝插入位置（「## Safety Considerations」等標題前），markdown＝整個區塊。
  補不到的頁寫進 docs/_data/drug_reviews_uncertain.json（source＝pharmacokinetics）、列原因，gate 才知道不是漏做。

用法：
  python3 scripts/build_pharmacokinetics_reviews.py --cache <目錄> [--dry-run] [--out x.json] [藥 ...]
  python3 scripts/build_pharmacokinetics_reviews.py --list     # 只列公開頁有沒有 PK 區塊（不連網）
  python3 scripts/build_pharmacokinetics_reviews.py --check    # gate 用（不連網）
"""
import argparse
import datetime as dt
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import build_mechanism_reviews as M  # noqa: E402  仿單查詢、名稱比對、節錄清理一律重用，不改那支

REVIEWS = ROOT / "docs" / "_data" / "drug_reviews.json"
UNCERTAIN = ROOT / "docs" / "_data" / "drug_reviews_uncertain.json"
UNCERTAIN_SOURCE = "pharmacokinetics"
PREFIX = "nz-pk"
HEADING = "## Pharmacokinetics"
# 插入位置：安全性段之前；沒有就結論、查核紀錄、免責聲明之前（跟本站其他補段落的程式同一順序）
BEFORE = [r"^## Safety Considerations\b", r"^## Conclusion and Next Steps\b", r"^## Review Log\b", r"^## Disclaimer\b"]

# 仿單 12.3 裡的小標（照仿單原文用字）；只收這四類，其他小標（Specific Populations、Drug Interaction Studies…）當結尾
FACETS = [("Absorption", r"Absorption(?: and Distribution| and Bioavailability)?"),
          ("Distribution", r"Distribution(?: and Protein Binding)?|Protein Binding"),
          ("Metabolism", r"Metabolism(?: and Excretion| and Elimination)?|Biotransformation"),
          ("Excretion", r"Excretion|Elimination(?: and Excretion)?|Elimination/Excretion")]
STOP_HEADS = (r"Specific Populations?|Geriatric(?: Patients| Use)?|Pediatric(?: Patients| Use)?|Renal Impairment|"
              r"Hepatic Impairment|Drug Interaction(?: Studies)?|Drug-Drug Interaction[s]?|Food Effect[s]?|"
              r"Pharmacogenomics|Race|Gender|Sex|Body Weight|Cardiac Electrophysiology|In Vitro|Male and Female|"
              r"Patients with|Effect[s]? of|Immunogenicity|QT|Population Pharmacokinetics|Linearity")
ALL_HEADS = "|".join(p for _, p in FACETS) + "|" + STOP_HEADS
HEAD_RE = re.compile(r"(?:(?<=^)|(?<=[.)\]:;] )|(?<=[.)\]] ))(" + ALL_HEADS + r")\s*:?\s+(?=[A-Z0-9(])")
# 小標後面緊接另一個小標（「Elimination Metabolism Omeprazole is …」「Metabolism: In vitro …」）：HEAD_RE 的前文條件比不到，
# 切完再用這支把段首的小標剝掉（2026-12-24 用獨立寬偵測掃出 55 格，其中多數是真的小標外洩）
START_HEAD = re.compile(r"^(" + ALL_HEADS + r")\s*:?\s+(?=[A-Z0-9(])")
STOP_ONLY = re.compile(r"(?:(?<=^)|(?<=[.)\]:;] )|(?<=[.)\]] ))(?:" + STOP_HEADS + r")\s*:?\s+(?=[A-Z0-9(])")
LEAD_123 = re.compile(r"^\s*(?:12\.3\s*)?Pharmacokinetics\s*:?\s*", re.I)

# 節錄必須真的是藥動學內容（程式判定，不靠人讀）
PK_WORDS = re.compile(
    r"absor(?:b|ption|bed)|bioavailab|peak (?:plasma|serum)|c ?max|t ?max|half-?life|volume of distribution|"
    r"protein[- ]bound|protein binding|plasma protein|distribut|metaboli[sz]|cytochrome|cyp\d|excret|elimina|"
    r"clearance|renal|urine|f[ae]ces|biliary|steady state|auc\b|concentration|administration", re.I)
# 這些是別的段落的內容（作用機轉、適應症、用法用量）：整段節錄只剩這類字樣就不算藥動學
NOT_PK = re.compile(r"^\s*(?:the recommended dos|indicated for|is indicated)", re.I)
# 圖表說明（「Figure 4. Serial mean serum …」）不是敘述句，跳過它會讓節錄不再是原文的連續片段
FIGURE = re.compile(r"^\s*(?:Figure|Fig\.|Table|Chart)\s*\d", re.I)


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


def uncertain_items():
    d = load_json(UNCERTAIN, {"items": []})
    return d.get("items", []) if isinstance(d, dict) else d


def pk_label(inn, page_title, cache):
    """挑仿單：名稱比對與「單一成分、處方藥」的條件一律用 build_mechanism_reviews 的規則（原規則＋放寬組）。
    回傳 (label_row, base, tried) 或 (None, "", tried)。讀不到資料就讓例外往上丟（不靜默當成沒有資料）。"""
    tried = []
    rows = []
    for raw in dict.fromkeys([x for x in (inn, page_title) if x]):
        names = [raw]
        us = M.US_NAME.get(M.norm_base(raw))
        if us and us not in names:
            names.append(us)
        ex = M.US_NAME_EXTRA.get(M.norm_base(raw)) or M.US_NAME_EXTRA.get(M.norm_base_relaxed(raw))
        if ex and ex not in names:
            names.append(ex)
        for nm in names:
            variants = [(M.norm_base, "strict"), (M.norm_base_relaxed, "prodrug/salt moiety")]
            if not M.norm_base(nm):
                variants = [(M.keep_own_tokens(nm), "name made of salt words")]
            for nb, how in variants:
                base = nb(nm)
                if not base or base in tried:
                    continue
                tried.append(base)
                d = M.fda_results(base, cache)
                for r in d.get("results", []):
                    o = r.get("openfda", {})
                    gens = o.get("generic_name") or []
                    subs = o.get("substance_name") or []
                    if len(gens) != 1 or len(subs) > 1 or re.search(r",| AND |\band\b", gens[0], re.I):
                        continue
                    if nb(gens[0]) != base or not M.ester_ok(raw, gens[0]):
                        continue
                    if "HUMAN PRESCRIPTION DRUG" not in (o.get("product_type") or []):
                        continue
                    pk = (r.get("pharmacokinetics") or [""])[0]
                    if not pk.strip():
                        continue
                    routes = set(o.get("route") or [])
                    systemic = 1 if routes & {"ORAL", "INTRAVENOUS", "INTRAMUSCULAR", "SUBCUTANEOUS", "SUBLINGUAL", "BUCCAL"} else 0
                    brand = (o.get("brand_name") or [""])[0]
                    branded = 1 if brand and nb(brand) != base else 0
                    # 排序：全身給藥 → 12.3 段夠長（分格齊全）→ 原廠 → 版本新
                    rows.append((systemic, min(len(pk), 20000), branded, r.get("effective_time", ""), r, how))
                if rows:
                    rows.sort(key=lambda c: c[:4], reverse=True)
                    return rows[0][4], base, tried
    return None, "", tried


def split_facets(pk_text):
    """12.3 原文依仿單自己的小標切成 Absorption／Distribution／Metabolism／Excretion；回傳 [(小標, 原文)]。"""
    s = re.sub(r"\s+", " ", pk_text).strip()
    s = LEAD_123.sub("", s)
    s = re.sub(r"^\s*12\.3\s*", "", s)
    marks = [(m.start(), m.end(), m.group(1)) for m in HEAD_RE.finditer(s)]
    if not marks:
        return []
    out = []
    for i, (a, b, head) in enumerate(marks):
        end = marks[i + 1][0] if i + 1 < len(marks) else len(s)
        label = next((lab for lab, pat in FACETS if re.fullmatch(pat, head)), None)
        if not label:
            continue
        body = s[b:end].strip()
        while True:  # 段首還有小標就往下剝（外層小標在這一段沒有內容）
            m2 = START_HEAD.match(body)
            if not m2:
                break
            h2 = m2.group(1)
            lab2 = next((lab for lab, pat in FACETS if re.fullmatch(pat, h2)), None)
            head, label, body = h2, lab2, body[m2.end():].strip()
            if lab2 is None:
                body = ""
                break
        if label and body:
            out.append((head.strip(), body))
    # 同一個小標出現兩次（仿單分劑型寫）只取第一段
    seen, uniq = set(), []
    for head, body in out:
        if head.lower() in seen:
            continue
        seen.add(head.lower())
        uniq.append((head, body))
    return uniq


def trim(body, max_sent=2, max_len=420):
    """節錄照原文取前 1～2 句（拿掉 [see …] 與段落編號），整句結束才收；太短（<90 字）時多收一句。"""
    t = M.clean_label(body)
    picked = []
    for x in M.sentences(t):
        if len(x) < 12 or FIGURE.match(x):
            if picked:
                break   # 中間跳過一句，節錄就不再是原文的連續片段
            continue
        if picked and len(" ".join(picked + [x])) > max_len:
            break
        picked.append(x)
        if len(picked) >= max_sent and len(" ".join(picked)) >= 90:
            break
        if len(picked) >= max_sent + 1:
            break
    out = " ".join(picked).strip()
    if not out.endswith((".", ")", "%")):
        return ""
    return out


def build_block(name, src, accessed, facets):
    """整個 Pharmacokinetics 區塊的 markdown（程式產生；gate 會用同一支重算比對）。"""
    us = (src.get("us_generic") or "").lower()
    as_us = f" (listed in the United States as {us})" if us and us != name.lower() else ""
    lead = (f"The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the "
            f"US FDA-approved prescribing information for {name.lower()}{as_us}. It describes the drug substance itself, "
            f"not any prediction on this page; the dosage forms and approved uses covered by that label may differ "
            f"from the products funded in New Zealand.")
    rows = ["| Phase | Quoted from the US prescribing information |", "|------|------|"]
    for head, text in facets:
        rows.append(f"| {head} | \"{M.md_safe(text)}\" |")
    tail = (f"Source: [{src['title']}]({src['url']}), label version {src['label_version']}; accessed {accessed}.")
    return f"{HEADING}\n\n{lead}\n\n" + "\n".join(rows) + f"\n\n{tail}\n"


def facet_problems(facets):
    """程式判定：每一格都要有藥動學內容，不能是用法用量或空句。"""
    bad = []
    for head, text in facets:
        if NOT_PK.search(text) or not PK_WORDS.search(text):
            bad.append(head)
    return bad


def regen(rec):
    """依紀錄自己的 sources 重算 markdown（gate 用：頁面上的區塊與紀錄要對得起來）。"""
    s = rec["sources"][0]
    return build_block(s["drug_name"], s, s["accessed"], [(f["phase"], f["text"]) for f in s["facets"]])


# ---- gate（scripts/check_seo_docs.py 第 24 項，2026-12-24）
def gate_errors():
    recs = records()
    pk = [r for r in recs if r.get("action") == "section" and r.get("id", "").startswith(PREFIX + "-")
          and r.get("status") not in ("withdrawn", "superseded", "resolved_by_regeneration", "resolved_by_program")]
    covered = {r["file"] for r in pk}
    listed = {i.get("file") for i in uncertain_items()
              if i.get("source") == UNCERTAIN_SOURCE and i.get("status") in ("open", "unresolvable")}
    errs = []
    pages = [p for p, _t, _fm in M.public_pages()]
    miss = [p.name for p in pages if p.name not in covered and p.name not in listed]
    if miss:
        errs.append(f"公開藥物頁沒有藥物動力學區塊、也沒列待查 {len(miss)} 頁：{'、'.join(miss[:8])}"
                    "（跑 python3 scripts/build_pharmacokinetics_reviews.py --cache <目錄> 再跑 scripts/apply_drug_reviews.py）")
    stale, badc, dup = [], [], []
    for r in pk:
        try:
            if r["markdown"].strip() != regen(r).strip():
                stale.append(r["id"])
        except Exception:
            stale.append(r["id"])
            continue
        b = facet_problems([(f["phase"], f["text"]) for f in r["sources"][0]["facets"]])
        if b:
            badc.append(f"{r['id']}（{'、'.join(b)}）")
    for p, t, _fm in M.public_pages():
        if t.count("\n" + HEADING + "\n") > 1:
            dup.append(p.name)
    if stale:
        errs.append(f"藥物動力學區塊跟紀錄的來源對不起來（手改過或程式改版）{len(stale)} 筆：{'、'.join(stale[:8])}"
                    "（重跑 scripts/build_pharmacokinetics_reviews.py）")
    if badc:
        errs.append(f"藥物動力學節錄沒有藥動學內容 {len(badc)} 筆：{'；'.join(badc[:5])}")
    if dup:
        errs.append(f"同一頁有兩個「{HEADING}」標題 {len(dup)} 頁：{'、'.join(dup[:8])}")
    return errs


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", default=None, help="openFDA 回應快取目錄（當不受信任資料；跟作用機轉共用）")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--out", help="--dry-run 時把新紀錄寫到這個檔")
    ap.add_argument("--list", action="store_true", help="只列公開頁有沒有 PK 區塊（不連網）")
    ap.add_argument("--check", action="store_true", help="gate：只檢查（不連網）")
    ap.add_argument("--date", default=dt.date.today().isoformat())
    ap.add_argument("drugs", nargs="*")
    a = ap.parse_args(argv)
    if a.check:
        errs = gate_errors()
        for e in errs:
            print("  -", e)
        print(f"藥物動力學守門：{'✗ ' + str(len(errs)) + ' 項' if errs else '✓'}")
        return 1 if errs else 0
    recs = records()
    have = {r["file"] for r in recs if r.get("action") == "section" and r.get("id", "").startswith(PREFIX + "-")}
    unc = load_json(UNCERTAIN, {"items": []})
    items = unc["items"] if isinstance(unc, dict) else unc
    listed = {i.get("file") for i in items if i.get("source") == UNCERTAIN_SOURCE and i.get("status") in ("open", "unresolvable")}
    targets = [(p, t, fm) for p, t, fm in M.public_pages() if not a.drugs or p.stem in a.drugs]
    if a.list:
        for p, _t, _fm in targets:
            print(f"{p.name}\t{'has' if p.name in have else 'uncertain' if p.name in listed else 'missing'}")
        print(f"公開頁 {len(targets)}；已有區塊 {sum(p.name in have for p, _, _ in targets)}；"
              f"列待查 {sum(p.name in listed and p.name not in have for p, _, _ in targets)}")
        return 0
    if not a.cache:
        sys.exit("要給 --cache <目錄>（openFDA 回應快取；當不受信任資料）")
    cache = Path(a.cache)
    cache.mkdir(parents=True, exist_ok=True)
    added, missing = [], []
    n_hit = 0
    for p, text, fm in targets:
        if p.name in have or (p.name in listed and not a.drugs):
            continue
        n_hit += 1
        name = M.front(fm, "title") or p.stem.replace("_", " ")
        inn = M.front(fm, "monitor_inn") or name
        try:
            row, base, tried = pk_label(inn, name, cache)
        except Exception as e:  # 讀不到資料就停這一頁並印出來，不靜默當成「沒有藥動學」
            print(f"  ✗ {p.name}：openFDA 查詢失敗（{e}）", file=sys.stderr)
            continue
        why = ""
        facets = []
        if row is None:
            why = (f"no single-ingredient US prescription label with a 12.3 Pharmacokinetics section for "
                   f"{' / '.join(repr(x) for x in dict.fromkeys(tried))} in openFDA "
                   f"(prodrug/salt moieties and INN→USAN names also tried; combination labels are not used)")
        else:
            pk_text = (row.get("pharmacokinetics") or [""])[0]
            for head, body in split_facets(pk_text):
                t = trim(body)
                if t:
                    facets.append((head, t))
            if not facets:  # 沒有小標：整段取前 2～4 句（到第一個不是 ADME 的小標為止）
                whole = LEAD_123.sub("", re.sub(r"\s+", " ", pk_text)).strip()
                ms = STOP_ONLY.search(whole)
                if ms and ms.start() < 120:
                    whole = ""   # 整段一開頭就是特殊族群段（Geriatric Pharmacology…），沒有可引用的一般藥動學文字
                elif ms:
                    whole = whole[:ms.start()].strip()
                t = trim(whole, max_sent=4, max_len=650) if whole else ""
                if t:
                    facets = [("Pharmacokinetics", t)]
            # 程式自驗：節錄必須是仿單 12.3 原文（清理後）的連續片段，不是就丟掉這一格
            hay = re.sub(r"\s+", " ", M.clean_label(re.sub(r"\s+", " ", pk_text)))
            facets = [(h, t) for h, t in facets if not facet_problems([(h, t)]) and t in hay]
            if not facets:
                why = ("the 12.3 Pharmacokinetics section of the selected US label has no quotable "
                       "absorption, distribution, metabolism or excretion text (section headings not found or "
                       "the text is not pharmacokinetic)")
        if why:
            missing.append({"file": p.name, "drug": p.stem, "reason": why, "tried": tried})
            continue
        o = row["openfda"]
        brand = (o.get("brand_name") or [""])[0]
        gen = o["generic_name"][0].lower()
        mfr = (o.get("manufacturer_name") or [""])[0]
        eff = row.get("effective_time", "")
        src = {
            "title": f"DailyMed: {brand.title() + ' (' + gen + ')' if brand and brand.lower() != gen else gen} prescribing information" + (f", {mfr}" if mfr else ""),
            "url": f"https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid={row['set_id']}",
            "set_id": row["set_id"],
            "label_version": f"{eff[:4]}-{eff[4:6]}-{eff[6:8]}" if len(eff) == 8 else eff,
            "section": "12.3 Pharmacokinetics",
            "accessed": a.date,
            "drug_name": name,
            "us_generic": gen,
            "via": "openFDA drug label API (https://open.fda.gov/apis/drug/label/)",
            "facets": [{"phase": h, "text": t} for h, t in facets],
        }
        before = next((b for b in BEFORE if re.search(b, text, re.M)), None)
        if not before:
            missing.append({"file": p.name, "drug": p.stem, "tried": tried,
                            "reason": "no place to insert the section on this page (none of the expected headings found)"})
            continue
        added.append({
            "id": f"{PREFIX}-{a.date.replace('-', '')}-{p.stem}-1",
            "drug": p.stem,
            "file": p.name,
            "action": "section",
            "before": before,
            "markdown": build_block(name, src, a.date, facets),
            "summary": f"Pharmacokinetics section added ({', '.join(h for h, _ in facets)}), quoted from the US FDA-approved prescribing information",
            "finding": ("頁面原本沒有藥物動力學段落；藥動學是藥物本身的藥理事實（不是模型預測），"
                        "依美國 FDA 仿單 12.3 Pharmacokinetics 原文節錄補上一個區塊，附可點的出處、仿單版本與取用日期。"
                        "模型預測、證據等級與其他正文不動。"),
            "note": ("Pharmacokinetic data for this drug were not in the compiled report data; the section quotes the "
                     "Pharmacokinetics section (12.3) of the cited US FDA-approved prescribing information."),
            "sources": [src],
            "checked": a.date,
            "method": "scripts/build_pharmacokinetics_reviews.py（2026-12-24 建）",
        })
    print(f"命中（還沒處理的公開頁）{n_hit}；新區塊 {len(added)}；找不到來源 {len(missing)}")
    if a.dry_run:
        if a.out:
            Path(a.out).write_text(json.dumps({"added": added, "missing": missing}, ensure_ascii=False, indent=1), encoding="utf-8")
        return 0
    d = load_json(REVIEWS, {"records": []})
    (d["records"] if isinstance(d, dict) else d).extend(added)
    dump_json(REVIEWS, d)
    seen = {(i.get("file"), i.get("source")) for i in items}
    for m in missing:
        if (m["file"], UNCERTAIN_SOURCE) in seen:
            continue
        items.append({"file": m["file"], "drug": m["drug"], "source": UNCERTAIN_SOURCE, "status": "open",
                      "added": a.date, "issue": "No pharmacokinetics section could be sourced for this page",
                      "searched": ["openFDA drug label (US prescribing information), 12.3 Pharmacokinetics"],
                      "reason": m["reason"]})
    dump_json(UNCERTAIN, unc)
    return 0


if __name__ == "__main__":
    sys.exit(main())
