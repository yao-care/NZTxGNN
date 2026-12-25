#!/usr/bin/env python3
"""藥物頁的「在地仿單（Medsafe data sheet）」區塊 —— NZTxGNN 薄殼（2026-12-25 建）。

共用程式在母 repo `.claude/local_smpc_lib.py` ＋ adapter `.claude/local_smpc_medsafe.py`，
由 .claude/sync_site_tools.py 同步到 `tools/txgnn/.claude/`；本檔只給一份設定
（adapter 名、段落的在地字樣、從哪裡取鍵、頁面文字），不重複實作抓取、切段、節錄、gate。

取哪一節：4.1 Therapeutic indications（Medsafe 資料表照 SmPC 格式分節）。
  (1) 本站頁面已有兩個區塊取自**美國 FDA 仿單**：作用機轉（2026-11-19）與藥物動力學（2026-12-24）。
      Medsafe 資料表的 5.1／5.2 講的是同樣的事，加上去是重複、不是差異化。
  (2) 4.1 是「這個藥在紐西蘭核准治什麼」，頁面上原本沒有任何地方講：快速總覽的原適應症格寫
      「Not recorded in the local data」（Pharmac 給付清單只有品項與價格，沒有適應症文字）。
  (3) 核准適應症各國真的不一樣，而且 Medsafe 的用字是紐西蘭自己的，是英文 10 站之間最不會重複的一段。
  不翻譯（本站語言就是英文）。

**鍵：本站是 30 站裡唯一用商品名對照的站**（用戶 2026-12-25 裁定；理由與限制見
`tools/txgnn/.claude/local_smpc_medsafe.py` 的檔頭與 CLAUDE.md「在地仿單（Medsafe data sheet）區塊」）：
Medsafe 索引列的是商品名、不是登記號，本站快照 own 是 Pharmac 品項代碼，兩邊沒有共同編號。
只做正規化後的**完全相符**、而且必須**唯一對到一筆**；對到兩筆以上就不用那個商品名，
整頁沒有唯一相符的商品名就列待查。**不做模糊比對、不做子字串、不做相似度。**

用法：
  python3 scripts/build_local_smpc_reviews.py --cache <目錄> [--dry-run] [--out x.json] [藥 ...]
  python3 scripts/build_local_smpc_reviews.py --list     # 只列公開頁有沒有區塊（不連網）
  python3 scripts/build_local_smpc_reviews.py --check    # gate 用（不連網）
  python3 scripts/build_local_smpc_reviews.py --cache <目錄> --verify   # 對原始 PDF 重新切段複查
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools" / "txgnn" / ".claude"))
import local_smpc_lib as L  # noqa: E402
import local_smpc_medsafe as MS  # noqa: E402  （import 就註冊 adapter「medsafe」）

DOCS = ROOT / "docs"

CFG = {
    "site": "NZTxGNN",
    "label": "在地仿單（Medsafe data sheet）區塊",
    "adapter": "medsafe",
    "lang": "en-NZ",
    "prefix": "nz-lsmpc",
    "key_name": "Pharmac item code / brand name",
    "heading": "## Approved Indications in New Zealand",
    # 插入位置：細胞毒性／安全性段之前（同 scripts/build_pharmacokinetics_reviews.py 的順序，Cytotoxicity 在前）
    "before": [r"^## Cytotoxicity\b", r"^## Safety Considerations\b",
               r"^## Conclusion and Next Steps\b", r"^## Review Log\b", r"^## Disclaimer\b"],
    "section": "4.1 Therapeutic indications",
    # Medsafe 資料表的段落標題（pdftotext 偶爾把編號與標題拆成兩行）
    "head_re": re.compile(r"^[ \t\x0c]*4[.,]?1[.)]?[ \t]*\n?[ \t]*Therapeutic\s+indications?[ \t]*:?[ \t]*$", re.M | re.I),
    "next_re": re.compile(r"^[ \t\x0c]*4[.,]?2[.)]?(?:[ \t]|\n)", re.M),
    "excerpt_opts": {"min_len": 60, "max_sent": 4, "max_len": 700, "hard_max": 1100,
                     "max_lines": 8, "min_total": 8},
    # 頁首頁尾（資料表常把這些印在段落中間）：不是段落內容，節錄要跳過
    "junk_re": re.compile(r"^(?:Page\s*\d|NEW ZEALAND DATA SHEET|Data Sheet\b|Version\s*\d|"
                          r"\d{1,2}\s+\w+\s+20\d\d$|Medsafe\b|CONFIDENTIAL)", re.I),
    # 節錄要真的是適應症內容（程式判定，不靠人讀）
    "indication_words": re.compile(
        r"indicated|indication|treatment|treat\b|prevention|prophylaxis|relief|relieve|management|"
        r"symptomatic|adjunct|therapy|used (?:in|for|as)|for the (?:treatment|prevention|relief|management)|"
        r"in (?:patients|adults|children)|contraception|anaesthe|analgesi|immunisation|vaccination|"
        r"replacement|supplement|diagnos", re.I),
    # 原條件（上面）不動，另加一組：4.1 有時只是一串病名（「Hypertension.」「Angina pectoris」），
    # 沒有任何適應症動詞；那種也算合法的適應症文字，只要不是別的段落的內容就收。
    "not_indication": re.compile(r"^\s*(?:Dose|Dosage|Contra-?indications|Hypersensitivity to|Do not |"
                                 r"Special warnings|Method of administration|The recommended dose)", re.I),
    "snapshot": ROOT / "snapshots" / "nz_licenses.json.gz",
    "snapshot_key": "own",
    "drugs_dir": DOCS / "_drugs",
    "reviews_file": DOCS / "_data" / "drug_reviews.json",
    "uncertain_file": DOCS / "_data" / "drug_reviews_uncertain.json",
    # 切段結果（整段 4.1 原文＋來源 PDF 的 sha256）：gate 用它把區塊重算一次；--verify 會對原始 PDF 複查
    "sections_file": ROOT / "config" / "local_smpc_sections.json",
    # 商品名 → 資料表連結的對照（建置時從 Medsafe 索引存下來）：gate 不連網也能重算商品名比對
    "index_file": ROOT / "config" / "medsafe_index.json",
    # 待查清單的說明字樣（共用程式的預設是荷蘭文，試點站 NlTxGNN 用的；本站是英文站，自己給一份）
    "why_no_key": "no {key} for this drug in {snap}",
    "none_label": "(none)",
    "why_wrong_lang": "not a New Zealand data sheet",
    "why_no_section": "no section {section} in this data sheet",
    "why_unusable": "(section {section} has no usable text)",
    "uncertain_source": "local smpc",
    "uncertain_issue": "No Medsafe data sheet section 4.1 could be matched for this page",
    "doc_lang_re": re.compile(r"NEW ZEALAND DATA SHEET|Therapeutic indications|Dose and method of administration", re.I),
    "max_candidates": 6,
    "via": "Medsafe data sheet index (datasheet.htm) + data sheet PDF; matched by brand name",
    # 頁面文字（英文；全部由程式填）
    "lead": ("The text below is quoted verbatim from section {section} of the New Zealand data sheet for "
             "{product}, as published by {regulator}. It is the indication approved in New Zealand for that "
             "product itself — not a prediction on this page. The data sheet was matched to this page by an "
             "exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence "
             "numbers); other products containing the same active ingredient may have different approved "
             "indications."),
    # Medsafe 的資料表索引沒有日期欄，資料表本身也只有 8／315 份在內文寫得出可靠的製備日期，
    # 所以出處句不寫日期（別站的索引有日期的照寫）。
    "tail": ("Source: [{title}]({url}), section {section}; matched from Pharmac item {licence_id}; "
             "accessed {accessed}."),
    "source_title": "{product} — New Zealand data sheet ({regulator})",
    "summary": "Section {section} of the New Zealand data sheet for {product} added as a quotation",
    "finding": ("頁面原本沒有紐西蘭核准適應症的原文（快速總覽的原適應症格寫「Not recorded in the local data」）。"
                "核准適應症是藥品本身的事實、不是模型預測，依 Medsafe 資料表 4.1 原文節錄補上一個區塊，"
                "附可點的出處、Pharmac 品項代碼、兩邊的品名原文與取用日期。模型預測、證據等級與其他正文不動。"
                "本站的鍵是商品名（Medsafe 索引沒有登記號），只收正規化後完全相符且唯一的一筆。"),
    "note": ("The approved indication was not in the data compiled for this report; this section quotes "
             "section {section} of the New Zealand data sheet published by {regulator}. The data sheet was "
             "matched by an exact, unique brand name, not by a regulator licence number."),
    "method": ("scripts/build_local_smpc_reviews.py（2026-12-25 建；共用程式 tools/txgnn/.claude/local_smpc_lib.py"
               "＋adapter local_smpc_medsafe.py，商品名完全相符且唯一才收）"),
    "reason_no_candidate": ("no Medsafe data sheet uniquely matched by brand name among the {n} Pharmac item(s) "
                            "of this drug"),
    "reason_no_section": "the matched New Zealand data sheet has no usable section {section}",
}


def gate_errors():
    """gate（scripts/check_seo_docs.py）用：共用四項＋本站的商品名比對重算。"""
    errs = L.gate_errors(CFG)
    try:
        errs += MS.gate_match_errors(CFG, L.live_records(CFG))
    except Exception as e:
        errs.append(f"{CFG['label']}：商品名比對重算失敗（{e}）")
    return errs


if __name__ == "__main__":
    sys.exit(L.main(CFG))
