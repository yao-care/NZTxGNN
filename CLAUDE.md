# NZTxGNN - Claude CLI 使用指引

紐西蘭站（Pharmac 給付清單藥品的老藥新用預測）。網站：https://nztxgnn.yao.care/ 。
站群共用的維運流程在母目錄 txgnn 的 CLAUDE.md；本站自己的規則寫在這裡。

- 本專案結果僅供研究參考，不構成醫療建議；老藥新用候選需經過臨床驗證才能應用；所有網站頁面需包含 YMYL 免責聲明。

---

## 藥物頁查核機制（2026-11-12 起）

用戶 2026-11-12 決定：30 站各有自己的查核機制，核心流程比照 TwTxGNN（Tw 的 CLAUDE.md「藥物頁人工查核紀錄」「藥物頁許可證表與張數」兩節）。
本站照 UsTxGNN 的試做版建立，規則與程式都在本 repo，頁面文字用英文、依據是紐西蘭 Pharmac 給付清單（Pharmaceutical Schedule）。

| 環節 | 本站檔案 | 說明 |
|------|----------|------|
| 查核紀錄 | `docs/_data/drug_reviews.json` | 單一真實來源，欄位同 Tw（correct／annotate／rereview／rereview_result／header_level／description_level、history、status） |
| 套用 | `scripts/apply_drug_reviews.py` | 套到 `docs/_drugs/*.md`：查核框 `<!-- review:begin id -->`、每頁「## Review Log」表；可重複執行；`--check` 只檢查、`--touch` 連 last_modified_at 一起改 |
| 頁首等級 | `src/nztxgnn/regulatory/page_format.py` | 頁首＝Quick Overview「Evidence Level」格的**第一個**等級（主預測）。2026-11-12 實測本站現有頁面全部是這個規則（第一個等級跟格內最高等級不同的頁也照第一個），照實寫成程式；Tw 是整格取最高，本站不同 |
| 撤回預測 | `src/nztxgnn/regulatory/withdrawn.py` | verdict=withdraw 的預測不進證據監測（`scripts/extract_drug_list.py`）、搜尋索引與 FHIR（母目錄 `.claude/rebuild_search_index.py`、`.claude/sync_fhir_levels.py` 會讀本站這支） |
| 許可證 | `scripts/sync_license_tables.py`（程式表前後有 `<!-- licenses:begin/end -->` 標記）、`snapshots/nz_licenses.json.gz`、`scripts/build_license_snapshot.py`、`src/nztxgnn/regulatory/licenses.py` | 快照存事實層與本藥號碼、程式表列；gate 依快照驗市場段落的號碼屬於本藥、狀態列與張數列＝事實層、表格列狀態不跟事實相反 |
| 刪改轉紀錄 | `scripts/reviews_from_edits.py` | 依 git 前後版本或依成分重建刪句後（`scripts/license_rebuild_run.py` 會自動跑）把正文刪改轉成 correct 紀錄 |
| 待查清單 | `docs/_data/drug_reviews_uncertain.json`、`scripts/check_original_indications.py` | 原適應症交叉驗證；本站證據包的許可證紀錄目前沒有適應症文字時，可比對 0 頁（程式照實回報） |
| gate | `scripts/check_seo_docs.py` 第 17–20 項 | 紀錄都已套用、許可證＝快照、頁首等級、撤回預測沒有對外發布 |

原則（同 Tw）：基本事實照主管機關資料更正；模型預測原文不刪不改寫，只加註；證據等級與決策只經重審（rereview → rereview_result）變更。

改頁之後要跑：

```bash
python3 scripts/apply_drug_reviews.py          # 重套查核紀錄（sync_notes_to_docs.py、license_rebuild_run.py、每週排程結尾都會自動跑）
python3 scripts/build_license_snapshot.py --ws <工作目錄>   # 證據包或事實層變了才要（排程會自動跑）
python3 scripts/check_seo_docs.py              # 必須 exit 0
```

2026-10-31～11-06 許可證修正時直接刪掉的矛盾子句（10-31 58ced9c7、11-06 80993f23／56ff65d7／827800db／e6c733d5／8445a9f3），2026-11-12 由 scripts/reviews_from_edits.py 依 git 前後版本轉入（530 筆、320 頁；其中 9 筆因報告在 11 月經 AI 重產、原句已不在頁面，標 resolved_by_regeneration）。
`scripts/sync_notes_to_docs.py` 依 notes 重寫整頁時會重套紀錄，notes 裡的舊錯句會被紀錄再更正一次。
2026-11-12 正文許可狀態對事實層掃描：tetracycline 在 11 月 AI 重產時照證據包（全標 Cancelled only）寫「cancelled-only in New Zealand」，Pharmac 清單 2 筆都是現行列載；以 `nz-lic-20261112-tetracycline-1` 刪掉該句。

## 作用機轉段的資料來源與查核機制（2026-11-19）

seo-ops 轉交：搜「<藥名> mechanism of action／moa」落在本站藥物頁的排名 30–99，因為頁面寫「Detailed mechanism of action data is not available in the data compiled for this report」。
2026-11-19 量測：公開藥物頁 461 頁有 409 頁在「Why is This Prediction Reasonable?」段這樣寫（證據包 drugbank.source＝vocab_only、mechanism_of_action＝None，AI 照實寫「沒有資料」；另 3 處在「Conclusion and Next Steps」，是待辦或已有查核框的句子，不動）。
作用機轉是藥物本身的基本藥理事實、不是模型預測，所以照查核機制補：每段都節錄官方仿單或資料庫原文、附可點的出處與取用日期，不自己寫。

- 來源評估（2026-11-19，雲端實測）：
  - Medsafe Data Sheet（紐西蘭主管機關仿單，最適合）：2026-11-19 當時判定「沒有可下載的清單或 API、舊的 PDF 網址已不通」，
    **2026-12-25 重測發現這兩點都不成立**（當初只試了 /DbSearch/InfoSearch 這個 Blazor 互動頁就下結論）：
    `https://www.medsafe.govt.nz/profs/Datasheet/datasheet.htm` 是完整索引、實測 200、含 **2,318 個 PDF 連結**；
    `/profs/datasheet/m/Metforminmylantab.pdf` 實測 200、pdftotext 32,827 字（有文字層）。
    索引列的是**商品名**不是 INN，所以直接拿 monitor_inn 在索引文字找只命中 215/477（45%），改用 Pharmac 快照的品名當鍵可大幅提高。
    結論：Medsafe 可以程式取得，之後的在地仿單區塊應優先用它取代美國仿單。
  - 證據包／data/ 的 DrugBank 欄位：本站證據包只有 vocab（drugbank.mechanism_of_action 全是 None），而且 DrugBank 文字授權不允許轉載，沒用。
  - **美國 FDA 核准仿單（採用）**：openFDA drug label API（https://api.fda.gov/drug/label.json，雲端可連、免金鑰每日 1,000 次；FDA 仿單是美國政府公開資料），連結到 NLM DailyMed 同一份 SPL（setid）。PLR 格式用「12.1 Mechanism of Action」，抗感染藥 12.1 只有一句時接 12.4 Microbiology 的「Mechanism of Action」小標，舊格式用「Clinical Pharmacology」段（沒有小標時從第一句講作用、不講藥動學的句子起，到第一句藥動學句為止）。
  - ChEMBL drug mechanism 表（CC BY-SA 3.0，結構化：作用機轉＋標靶）：美國沒有仿單時的備援；ChEMBL API 從雲端很慢（每次 5 秒～3 分鐘）。
  - NCBI／PubChem：沒有逐藥的作用機轉欄（PubChem 的 Pharmacology 段多半轉自 DrugBank），沒用。
- `scripts/build_mechanism_reviews.py --cache <目錄>`：掃公開頁「不可得」那句 → 依 front matter monitor_inn（NZ 的 INN 寫法另對 USAN，表在 US_NAME，例 clomifene→clomiphene、benzatropine→benztropine、rifampicin→rifampin）查 openFDA，只用單一成分、主成分名（去鹽類；酯類要相同，fluticasone furoate≠propionate）跟本頁相同的處方藥仿單；
  排序：全身給藥（外用仿單常寫「X 治療痤瘡的機轉不明」）→ 節錄夠長 → 有 12.1 → 有品牌名（多半是原廠）→ 版本新。美國只有複方仿單的（glecaprevir、sacubitril、tezacaftor…）只節錄 12.1 裡講本藥成分的句子並寫明是複方。
  節錄照原文 2～4 句（拿掉「[see …]」交互參照與段落編號，前幾句只講生理背景時以「[…]」接上第一句講到本藥的句子），不改寫。紀錄寫進 `docs/_data/drug_reviews.json`（action＝mechanism，id `nz-moa-<日期>-<藥>-1`，sources 附 url、accessed、excerpt、label_version、section、set_id）；美國仿單與 ChEMBL 都沒有的，列進 `docs/_data/drug_reviews_uncertain.json`（source＝mechanism of action，附原因）。已有紀錄的頁不重抓。`--no-chembl` 只查仿單（ChEMBL 慢時先跑），`--list` 只列仍寫「不可得」的頁。
- `scripts/apply_drug_reviews.py` 的 mechanism：只把「不可得」那句（句子後半是 AI 推論的，連接詞後的部分保留、首字母大寫）換成「According to the … section of the US FDA-approved prescribing information for <藥>: "…" ([DailyMed: …](…), label version …; accessed …)」，不加框；Review Log 列原句與出處。模型預測與其他正文不動；「To proceed」清單裡的「Detailed mechanism of action data」待辦條目不改。
- gate 第 21 項（`scripts/check_seo_docs.py`，函式在 build_mechanism_reviews.gate_errors）：公開頁仍寫「不可得」、既沒有 mechanism 紀錄也沒列待查的，擋下；有紀錄沒套上的由第 17 項擋。
- 2026-11-20 補做（照各站同日推出的版本更新本站 build_mechanism_reviews.py：偵測改成正文章節裡同時有作用機轉／資料／不可得字樣的短句，原 regex 漏掉「is not currently available」「The compiled data lack …」等寫法；同頁不只一句時每句各一筆紀錄（-1、-2…）；同頁別筆紀錄的更正文字與錨點句不當成「不可得」句；新增 `--fda-bulk <目錄>` 改讀 openFDA 全量下載檔，不吃 API 配額；選仿單規則不變）：
- 2026-11-20 試跑母目錄「交付前驗證」規則時補做：偵測改成原條件不動、另加新增寫法（L2，比中的再用 NOT 排除以缺資料為前提的模型推論），字樣用獨立、更寬的偵測全量掃出的候選句逐句標註校準（A 沒有漏、B 沒有誤中）；偵測漏抓的「不可得」句補 3 筆紀錄；節錄後面接著 AI 說明「上面描述依據」的句子（會讀成美國仿單的出處）12 筆改成那句在節錄前（原文不改，只換順序）；同頁重複引用同一段節錄的 1 筆改成指向上方節錄的一句（附同一個來源連結）；以上同 id 重發，前版存 history。程式另加 reorder_src_tail、同頁已引用同一段節錄時改指向上方（產生器 txgnn/.claude/moa_rollout_20261119/fix_20261120/）。
  ChEMBL 恢復可連，待查的 71 頁重跑，27 頁補上紀錄（ChEMBL 26、仿單 1），44 頁仍查不到（待查清單更新原因、標已查 ChEMBL；補上的 27 筆標 resolved）；新偵測另找到 33 頁漏掉的句子，30 頁補上仿單節錄、3 頁列待查。合計 395 筆紀錄、47 頁待查。gate 第 21 項改成「仍寫不可得、又沒列待查」就擋（不再只看有沒有紀錄）。
- 注意：節錄的是美國仿單，劑型與適應症可能跟紐西蘭產品不同（例 calcitriol、clobetasol 取到外用仿單）；文字上已寫明「US FDA-approved prescribing information」。sync_notes_to_docs.py 整頁重寫後會重套紀錄（claim 是頁面原句）；報告重產、原句改寫後要再跑 build_mechanism_reviews.py。
- 2026-12-01 放寬比對重抓（用戶決定「放寬比對重跑，查不到的結案」）：`scripts/build_mechanism_reviews.py` 原規則不動，另加一組只在原規則找不到時才試的規則（PRODRUG_MOIETIES：前驅藥載體與鹽類字樣，例 olmesartan medoxomil、perindopril erbumine，每筆附理由，不同的活性酯照舊不放寬；US_NAME_EXTRA：INN→USAN 補表，例 calcipotriol→calcipotriene；keep_own_tokens：藥名本身就是鹽類字樣的 arginine、magnesium sulfate 等以前被當成沒有 INN），`--retry-uncertain` 重抓已列待查的頁。結果：作用機轉待查 open 47 項 → 0；找到來源 6 頁（6 筆：美國仿單 6、ChEMBL 0），仍查不到的 41 頁標 unresolvable（searched 列出試過的名稱與來源），頁面已不寫「不可得」的 0 項標 resolved。
- 2026-12-01 補做（用戶要求不留待決事項）：ethinylestradiol 美國只有複方仿單，原節錄的 12.1 句子講的是複方與痤瘡改善的關係、不是本藥作用機轉，`nz-moa-20261201-ethinylestradiol-1` 同 id 重發改用 ChEMBL CHEMBL691（Estrogen receptor alpha agonist），前版存 history；`scripts/apply_drug_reviews.py` 的 mechanism 分支補上「頁面停在前版節錄時換成新版」（以前同 id 重發的 mechanism 紀錄套不上，要手改頁面）。

## 正文 Pharmac 品項張數由程式改寫（2026-11-24）

用戶 2026-11-24 決定（各站同日「許可證張數與狀態不再每週過期」）：每週許可證排程只改概覽表狀態列／張數列與程式表，正文寫死的張數會跟著 Pharmac 清單過期、讓 checker 擋頁。
本站市場段落的表 2026-11-06 起已是程式產生（`scripts/sync_license_tables.py`，`<!-- licenses:begin/end -->`），這次只做正文張數。
- `scripts/rewrite_license_counts.py`＋`src/nztxgnn/regulatory/count_prose.py`（照 AuTxGNN 移植，同為給付清單、英文句型）：依快照事實層改寫「three Pharmac Schedule items」「the 2 listings」「N of M …」這類句型明確的品項張數；
  有保留、講證據包或查詢、相對數、劑型／廠商／單方複方子集、fully subsidised 子集、Medsafe 或其他國家口徑、表格顯示筆數、partial 頁不動；同一行有判斷不了的整行不動；0／1 單複數、「only／all」前提句不改，`--list`／`--uncertain` 列待查。
  句子含 indication 等字樣（NOT_LICENSE）不當成張數句。不寫查核框（同 Au／Kr／My／Tw）；查核紀錄 replacement／anchor 所在的句子不改。
- 掛鉤：`apply_drug_reviews.py`（非 --check）結尾先重排程式表（`sync_license_tables.run`，沒有 data/bundles 的頁略過）再改寫張數；`build_license_snapshot.py` 寫完快照後同樣兩步（`--no-rewrite` 不跑；
  `license_rebuild_run.py` 轉紀錄前那次建快照用 `--no-rewrite`，免得改寫被當成刪改轉成紀錄）；母目錄排程在 checker 前跑 build_license_snapshot。gate 第 22 項擋「再跑一次會變」（2026-11-24 以假句實測會擋、改寫後通過）。
- 2026-11-24 全量量測（公開頁 461 頁，排除 noindex 7 頁、轉址頁）：正文張數句由程式改寫 0 句（11-06～11-12 刪句後正文剩的張數句都跟事實一致）、判斷不了 0 句；
  另寫的獨立寬偵測（同句有數字＋Pharmac／item／listing／licence 字樣）正文 29 句：多是 DDI「only entry」「one known use」等誤中，張數句（fluoxetine、framycetin、phenol、tenoxicam「two New Zealand licences」、polymyxin_b「Both products」）都等於事實；
  再掃「the only／one … product」：erythromycin「The only New Zealand product is an intravenous injection」（實為 3 個品項、都是靜脈注射）以 `nz-lic-20261124-erythromycin-1` 更正；
  hydrocortisone_acetate「The only local product is a rectal foam」（acetate 子集口徑）列待查。單方／複方說法（atomoxetine、dantrolene、metoprolol、montelukast、valsartan、glecaprevir）逐句對證據包成分欄都成立。
- 查核紀錄說明裡寫死的張數（`reviews_from_edits.figures()` 產生的「The Pharmaceutical Schedule lists N listings for this drug, N current; …」，510 筆、查核框顯示 509 處）同 id 重發成不寫數字的
  「The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures.」，前版存 history；`figures()` 也改成這句，新紀錄不再寫死張數。resolved_by_regeneration 的 9 筆不顯示、不動。
  checked 日期保留原值（更正內容沒變），查核紀錄表註明 revised 2026-11-24；309 頁 last_modified_at 依「正文有變」改 2026-11-24。
- checker 全量前後都是 0；gate exit 0。
- 2026-11-24 第二輪（用戶決定，處理第一輪列待查的事）：hydrocortisone_acetate「The only local product is a rectal foam」對照證據包 18 筆不成立（acetate 單方 2 筆直腸泡沫，另有 hydrocortisone 乳膏、軟膏、乳液、錠、注射與複方），
  以 `nz-lic-20261124b-hydrocortisone_acetate-1` 改成明講 acetate 單方子集、`-2` 拿掉同頁待辦的同一前提，待查項目標 resolved。
  含 indication 字樣的待辦寫死張數全站掃 7 句（fluoxetine、framycetin、phenol、tenoxicam「the two New Zealand licences」等），都等於事實層；tenofovir_disoproxil「for either product」是 11-06 紀錄的更正文字（事實 8 筆），同 id 重發成不寫數字。
  劑型全稱說法全站掃（only／all／both＋劑型、「marketed in New Zealand as …」）45 句，逐句對照證據包全部品項：不成立 3 句——betamethasone「All marketed forms are topical」（11-06 紀錄的更正文字，同 id 重發）與簡介「marketed … as topical products」（`nz-lic-20261124b-betamethasone-1`；另有 Celestone Chronodose 注射）、
  nystatin「The available forms are oral and vaginal only」（11-06 更正文字拿掉了原句的單方口徑，同 id 重發；複方另有乳膏、耳滴劑）；其餘成立、不改。
  另掃市場段落的舊表說明句：程式表列出證據包全部品項，「The table lists 5 of them」「The five main ones are listed below」「Main products:」「Main licences:」「The main ones are listed below」「Five representative entries:」「The remaining licences cover …」
  7 頁 8 句跟新表對不上（多數在 11-06 紀錄的更正文字或錨點句裡）：medroxyprogesterone_acetate、octreotide、olanzapine 的 11-06 紀錄同 id 重發、clozapine-2 改錨，其餘以 `nz-lic-20261124b-{clozapine,methotrexate,dexamethasone,mesalazine}-*` 刪掉或改寫。checker 全量 0、gate exit 0。

## 說明頁與證據等級頁的在地資料（2026-11-19）

用戶 2026-11-19 決定的第一批改版（母目錄 `.claude/gen_local_pages_20261119.py` 產生，不逐站手改）：說明頁（about／guide／sources／downloads／methodology，自有結構站只有證據等級頁與隱私頁）加本站資料區塊（`<!-- local-facts -->`）、證據等級頁的事實段與藥名表（`<!-- tier-facts -->`、`<!-- tier-table -->`）、隱私頁的適用法律／權利／著作權與資料來源段（`<!-- privacy-law -->`）；en／es／de 樣板站的共用長段落縮成一段（`<!-- local-condensed -->`）。
資料檔 `docs/_data/local_facts.json`、`docs/_data/evidence_tier_facts.json` 由 `scripts/local_facts.py`（＝母目錄 `.claude/local_facts_lib.py`）依藥物頁、許可證快照、查核紀錄、FHIR 算；`apply_drug_reviews.py`、許可證快照程式結尾會自動 `--write`，`check_seo_docs.py` 跑 `--check` 擋過期。跨站欄位（cross：本站獨有預測、30 站中位數）與頁面區塊只由母目錄產生器更新；藥物頁改等級、noindex 或預測後要在母目錄重跑。

## 藥物頁 description 句尾在地化（2026-11-19）

用戶 2026-11-19 決定（「藥物頁簡述在地化」，SEO 工具判定 30 站藥物頁近似重複，原因之一是 description 句尾都是同一句「原適應症：本地資料未記載」）：公開藥物頁（排除 noindex、轉址頁）front matter description 句尾的「Approved use: Not recorded in the local data」換成本站許可證快照事實層（`snapshots/*_licenses.json.gz`，經 `src/*/regulatory/licenses.py` 的 snapshot()）的品項數句子，資料名稱照本站口徑：Pharmac Schedule 品項（只寫筆數、不寫有效）。藥名、預測新適應症、等級字樣不動（母目錄 sync_description_levels.py 照舊對得到）；已有原適應症原文的頁不動。
例：abacavir「Approved use: Not recorded in the local data」→「In New Zealand: 2 Pharmac Schedule items」；2026-11-19 改了 368 頁。
由母目錄 `.claude/drug_meta_description.py --apply --site NZTxGNN` 產生（站上複本 `tools/txgnn/.claude/drug_meta_description.py --apply --root .`），改動記在 `docs/_data/description_local_log.json`（pages＝目前句尾與原字樣、entries＝每次改動前後整行，可還原）。快照數字變了重跑會換新數字；`apply_drug_reviews.py`、`build_license_snapshot.py` 結尾會自動 --apply，`check_seo_docs.py` 跑 --check 擋「還是未記載句尾」或「數字跟快照不符」。只改 front matter，lastmod_fix 不算正文改動、last_modified_at 不動。
同日修：`apply_drug_reviews.py`、`build_license_snapshot.py` 結尾重算 local_facts 的 atexit 掛鉤在結束時取不到 `__file__`（NameError，之前其實沒跑成），改成先算好路徑。

## 缺市場段落的公開頁補程式表（2026-11-24 第三輪）

用戶 2026-11-24 決定（比照 JpTxGNN 第二輪 `add_section`）：公開頁（非 noindex、非轉址）整頁沒有市場段落、證據包卻有許可證紀錄的，
`scripts/sync_license_tables.py` 的 `add_section` 在安全性段之前（沒有就結論、查核紀錄、免責聲明段之前）補「## New Zealand Market Information」與程式表；noindex 頁、證據包沒有紀錄的頁不補。
gate（licenses.py 的 page_problems 第 5 項）擋「公開頁快照有程式表列卻沒有市場段落」；PAGE_NOTE 放行新標題行。
2026-11-24 全量量測 5 頁（atorvastatin、azathioprine、cefazolin、sofosbuvir；teriflunomide 的已知用途頁標題「## Market information」改成本站標題、舊表換成程式表），補上；正文沒有跟新表矛盾的句子，沒有新查核紀錄。checker 前後都是 0、gate exit 0。

## 證據包收錯品項排除（2026-11-25 第五輪）

用戶 2026-11-25 決定（第五輪第 1 條）：`scripts/rebuild_licenses_by_ingredient.py`（11-06 依成分重建）比對前把鹽類、酯類字樣拿掉（base），ferrous fumarate 與 ferrous sulfate 都變成「ferrous」、fluticasone furoate 與 propionate 都變成「fluticasone」、hydrocortisone acetate 與 butyrate 都變成「hydrocortisone」，另一個鐵鹽或酯的 Pharmac 品項被收進本藥證據包。
- 排除表 `config/bundle_record_exclusions.json`（比照 CHTxGNN 第三輪；每條附 reason、basis）：證據包名在 bundles 裡，紀錄成分欄（Pharmac Chemical）沒有一段符合 require、或有一段符合 forbid 就排除；`src/nztxgnn/regulatory/record_exclusions.py` 判定，`scripts/exclude_mismatched_records.py` 移到 `tfda.excluded_records`（附 excluded、excluded_reason、excluded_basis；total_matches 扣掉；可重複執行）；rebuild_licenses_by_ingredient.py 重建時、collectors/nzfda.py 收集時照同一份規則不收（重建 dry-run 對這 8 個證據包 0 個要改）；`.github/workflows/license-refresh.yml` 在 license_refresh 之前跑（有移出就照常發新 Release）。
- 量測：報告確認組 ferrous_fumarate 1 筆（Ferro-Liquid＝ferrous sulfate）；另寫的獨立偵測（全部證據包，紀錄成分欄沒有本藥名每個字的）逐組看過，同類另有 ferrous_sulfate、ferrous_sulfate_anhydrous（收到 Ferro-tab、Ferro-F-Tabs＝ferrous fumarate）、fluticasone_furoate（Pharmac「Fluticasone」＝Flixotide／Seretide 與 Flixonase 都是 propionate，11 筆）、fluticasone_propionate（Breo、Trelegy＝furoate）、hydrocortisone_acetate（Locoid＝butyrate 4 筆）、hydrocortisone_butyrate（acetate 3 筆）、prednisolone_acetate（Minims＝sodium phosphate）。照收的：本藥母體（hydrocortisone、prednisolone、dexamethasone 之於其酯）、鹽類（cyclizine、disopyramide、desmopressin）與寫法。沒有頁的證據包裡另有酯類互收（betamethasone valerate／dipropionate、methylprednisolone acetate／sodium succinate、metoprolol tartrate／succinate），不影響頁面，沒列。
- 套用（證據包 Release data-20261116-083023）：8 個證據包移出 26 筆；證據包 local_regulatory 重算 5 個；ferrous_fumarate（3→2）、ferrous_sulfate_anhydrous（3→1）、fluticasone_furoate（13→2）、hydrocortisone_acetate（18→14）、prednisolone_acetate（4→3）概覽列、程式表、description 由程式同步；正文 2 筆新紀錄 `nz-lic-20261125-*`（fluticasone_furoate 待辦「available forms are inhaled and intranasal」、prednisolone_acetate「Only the ophthalmic route」——後者移出前就不成立，Redipred 口服液一直在表上）、`nz-lic-20261124b-hydrocortisone_acetate-1` 同 id 重發（說明拿掉 butyrate）。checker 前後 0；gate exit 0。

## 正文寫死的許可證狀態改成不寫死（2026-12-01）

用戶 2026-12-01 決定（DE、ES 試點後，其餘站照同做法分批做）：每週主管機關資料一改某張許可的狀態，正文寫死狀態或張數的句子（「全部有效」「唯一一張已註銷」「N 張中 N 張有效」「沒有註銷」等）就跟新事實矛盾，checker 擋頁、排程失敗；程式張數改寫（count_prose）管不到這類全稱／唯一／在市說法。
- 找法：母目錄 `.claude/status_claim_sim.py <站> <輸出.json>` 模擬「每頁許可證狀態變一張（一張失效，或多一張新許可）」，先套 count_prose、再跑 checker M3，留下會被擋的句子（程式區塊不算）；另寫獨立寬掃（全稱／唯一＋許可＋狀態字樣）逐句讀過。
- 2026-12-01 處理：新紀錄 `nz-lic-20261201s-*` 12 筆、既有紀錄同 id 重發約 3 筆（前版存 history）。只拿掉寫死的狀態與張數，其他事實保留，改成指向概覽表與程式許可證表；待辦與決策理由只拿掉前提，模型預測、證據等級、決策不動。
- 部分收錄頁：逐頁掃過，沒有沒保留語的全稱或寫死張數的狀態句（「至少 N」這類保留句不動）。
- 驗證：同一支模擬重掃 0 句；checker 全量 0、row-status 0；gate 通過；本機排程 exit 0（另註明者除外）；full_check.sh 通過。
- 之後新寫或重產的報告若又出現這類句子，重跑模擬即可找出。

## 概覽表同義列由程式同步（2026-12-01）

用戶 2026-12-01 決定（30 站量測，有不一致的照 FRTxGNN／ThTxGNN 做法改程式同步）：報告（AI）在概覽表另寫了跟程式狀態列「New Zealand Market Status」、張數列「Number of Pharmac Schedule Items」同義的列，每週排程的 sync_market_rows 不認，一直停在舊值。
- `scripts/sync_known_rows.py`：「Number of Approvals」（張數）、「Number of approvals」（張數），照同頁程式列的值同步（狀態類照狀態列、張數類照張數列）；寫「見上列」的指向寫法、頁上沒有程式列的頁、轉址頁、查核紀錄 claim／replacement／anchor 用到的列不動。`apply_drug_reviews.py`（非 --check）結尾每次跑（sync_notes_to_docs.py、每週排程 4b 都經過）；`check_seo_docs.py` 第 23 項擋兩列不一致。
- 2026-12-01 套用：10 頁（noindex 0 頁）同步，last_modified_at 改 2026-12-01；受查核紀錄保護而沒同步的 0 列；正文沒有因此矛盾的句子，沒有新查核紀錄。
- 驗證：apply --check 0、gate exit 0、full_check.sh 通過。

## 搜尋索引的原適應症改讀頁面（2026-12-01）

用戶 2026-12-01 決定「全部改讀頁面」（照 TwTxGNN 第七輪、JpTxGNN 51bc129）：搜尋索引 `docs/data/search-index.json` 的 drugs[].original 以前取自證據包（知識圖譜的英文已知適應症，或收錯品項的適應症），跟頁面對不上，SMART App 與站內搜尋顯示的是這個值。
- `scripts/sync_search_index_originals.py`：值＝頁面快速總覽「原適應症」列（列名照母目錄 drug_meta_description.py 的 ORIG_LABEL；原文照抄，只拿掉只有連結的「…PDF」與 markdown）；沒有這列用 front matter description 的「<原適應症標籤>：…」；都沒有＝空字串（SMART 顯示「—」）。截 50 字。母目錄 rebuild_search_index.py 會沿用既有 original，同步後重產不會被改回。
- `scripts/apply_drug_reviews.py`（非 --check）結尾每次跑；`scripts/check_seo_docs.py` 擋索引跟頁面不一致。
- 2026-12-01 套用：461 個藥中 460 個改變（頁面寫「本地資料未記載」的照抄那句；空字串 10 個）。頁面沒有改。

## 作用機轉節錄防重複（2026-12-01）

用戶 2026-12-01 問「未來不會重複發生吧」：ethinylestradiol 那筆是複方仿單講複方療效的句子被當成本藥機轉，原因在程式，所以補程式防線並照同一規則全量更正。
- `scripts/build_mechanism_reviews.py`（另成一組，原規則不動，標記 WEAK_EXCERPT_2026_12_01）：`weak_excerpt` 判定節錄沒有本藥作用機轉內容（講複方「the combination of／fixed-dose combination／consists of」、只寫機轉不明而沒有機轉內容、「X and Y is …」複方當主詞而後文不再提本藥）；複方仿單路徑的句子也過這個判定；選到的美國仿單節錄是 weak 時，ChEMBL 有具體機轉（不是 Unknown）就改用 ChEMBL，沒有就照用仿單。`chembl_source` 在本體編號查不到機轉時依 parent_molecule_chembl_id 查同一成分的鹽類（例 doxylamine succinate、minocycline hydrochloride、abacavir sulfate），來源附 note 寫明鹽類。
- 既有紀錄照同一規則更正：weak 的美國仿單節錄 6 筆同 id 重發改用 ChEMBL（前版存 history；ChEMBL 也沒有具體機轉的 cantharidin、edaravone、pentosan polysulfate、pirfenidone 照留仿單原文）。
- 之前標 unresolvable、ChEMBL 依鹽類查得到的頁：10 頁、新紀錄 10 筆（待查項目標 resolved，resolution 寫明依鹽類補查；仿單不重查，2026-12-01 已查過）。作用機轉待查剩 unresolvable 31 項（美國仿單與 ChEMBL 本體、鹽類都沒有）。
- `scripts/apply_drug_reviews.py` 查核紀錄說明寫明「官方仿單或資料庫」的節錄（ChEMBL 來源不是仿單）。
- 驗證：apply --check 0、gate 通過、逐語言抽頁讀過成品；full_check.sh 通過。
- 2026-12-01 追加（用戶：「不能每次重產後都靠 AI 去驗證」）：改成全部由程式做，不需要人或 AI 讀過才放行。
  - gate（`scripts/check_seo_docs.py` 作用機轉那一項，函式 build_mechanism_reviews.gate_errors＋weak_record_errors）：已套用的作用機轉紀錄，美國仿單節錄沒有本藥機轉內容、又沒有 weak_kept（程式查過 ChEMBL 也沒有具體機轉）就擋。
  - `scripts/build_mechanism_reviews.py --fix-weak`：程式自動把這類節錄同 id 重發改用 ChEMBL（前版存 history），ChEMBL 也沒有就標 weak_kept 並寫明查過的日期；ChEMBL 連不上時不動、回報，gate 照擋。
  - `scripts/sync_notes_to_docs.py` 重寫頁面後自動跑 `auto_after_regen`（補「不可得」句的附出處紀錄＋fix_weak），再重套紀錄；查不到來源的頁照舊列待查。
  - 翻譯記憶：非英文站同語言同一段英文節錄，沿用本站與同層各站紀錄裡已有的翻譯；真的沒有的新節錄才列出待翻（這時頁面維持原句，gate 會擋，不會發布未翻譯的節錄）。
  - 測試：拿掉 riluzole 紀錄、頁面還原「不可得」原句（模擬重產）→ gate 擋 → 只跑 auto_after_regen → 程式自動判定仿單節錄 weak、改用 ChEMBL、沿用翻譯 → gate 通過；把 abacavir 紀錄換回舊的複方節錄 → weak_record_errors 擋下。
- 2026-12-02 補做（用戶：「為什麼又留下一個事情沒做」）：翻譯也改成程式做，不留給人。全新節錄沒有翻譯記憶時，`scripts/build_mechanism_reviews.py` 的 `auto_translate`（標記 AUTO_TRANSLATE_2026_12_02）用 claude CLI 依固定規則翻（不增不減；藥名、基因與受體符號、數字、單位、「[…]」照原文；附本站已核可的譯例），譯文先過 `translation_problems`（空白或沒翻、少數字、少字母數字符號、「[…]」數目、句尾標點跟原文不一致（泰文不比）、沒有本站文字、長度比例），沒過就帶問題重翻一次，再沒過不寫紀錄、頁面維持原句、gate 擋；`auto_after_regen`（sync_notes_to_docs.py 重寫後）與 `--fix-weak` 都會自動翻。claude CLI 不可用時照舊列出、gate 擋。
  - gate（作用機轉那一項，`translation_record_errors`）對所有已存的譯文跑同一支檢查。規則先用 30 站既有 8,037 筆譯文校準（希臘字母名與單一字母可在地化，如 alfa1、bêta2、ดี3；純縮寫可在地化，如 DNA→ADN；中日韓長度下限另訂），全部通過；再以少數字、少 CYP3A4、沒翻、沒有本站文字、空白的假譯文確認會擋。
  - 測試：ES 拿掉 riluzole 紀錄、頁面還原原句、停用翻譯記憶（模擬全新節錄）→ 只跑 auto_after_regen → 自動翻譯通過檢查、補上 ChEMBL 紀錄 → apply、gate 通過；之後還原原紀錄。程式檢查只擋可機械判定的錯，不判斷語意。

## 新聞關鍵字、同義詞與搜尋來源（2026-12-02）

用戶 2026-12-02 決定（TwTxGNN 試點後逐站推；規則與理由見 TwTxGNN/CLAUDE.md「新聞關鍵字的藥物連結：修誤連…」「新聞試點：擴大來源…」兩節）：
- 改前：keywords.json 的適應症關鍵字是空的（2026-03-29 起），新聞比對不到任何適應症；比對用子字串，適應症新聞頁不分預測與原適應症。
- `scripts/news_lang.py`：各站共用、依站名取設定。本站：語言 en、在地詞放在 keywords.json 的「local」鍵、Google News hl=en&gl=NZ&ceid=NZ:en、同義詞語言「English as used in New Zealand」。
- `scripts/news_links.py`：keywords.json 每次由 synonyms.json（人工）＋ data/news/synonyms_auto.json（預測病名在地同義詞）＋每個預測病名的英文標準名重建（不沿用舊條目）；related_drugs＝預測適應症對上（related_basis 記是哪個預測、等級）、original_drugs＝原適應症提到，分開列；癌症等大類詞與程式判為太寬的詞只連 L1–L4 預測；人工同義詞表的詞不做太寬判定（大類與亞型刻意列在一起）。
- `scripts/build_news_synonyms.py`：claude CLI 依固定規則給每個預測病名 0～4 個「English as used in New Zealand」說法（只給專指這個病的、罕見病沒有通行說法就不給），每個詞過程式檢查（本站文字、長度、不是泛稱、同一個詞不指兩個病、不跟人工表衝突，拼音文字不分大小寫）。2026-12-02：820 個預測病名全部處理，收 296 個病名、428 個詞，不收 151 個。
- `scripts/fetchers/google_search.py`：依 keywords.json 有預測藥物的在地詞每小時輪查 60 個（近 7 天、每詞最多 10 則），news-monitor 排程在 news_links.py 之後、process_news.py 之前跑；查到的新聞仍要被關鍵字比對到才上頁面。
- `scripts/process_news.py` 換成跟 Tw 相同的版本：適應症新聞頁分「預測適應症相關」與「原適應症提及」兩張卡、每則新聞一行「對應」依據（預測名與等級／原適應症／新聞提到本藥）、英文整詞比對、在地詞最長詞優先、全大寫短縮寫大小寫相符、沿用上次配對先以現行規則複核。
- 本站原本沒有新聞總覽頁，新增 docs/news.md（標題＝新聞頁的母頁，本站語言）。
- gate（scripts/check_seo_docs.py）擋 keywords.json 跟重算不一致、同義詞沒過檢查或有預測病名還沒處理；母目錄 .claude/rebuild_search_index.py 寫完索引會自動補同義詞並重算。
- 量測（2026-12-02 本機：搜尋跑一輪 60 詞＋既有來源）：新聞 155 則、對到 62 則；新聞頁 藥物 99、適應症 24；關鍵字 823 個（有預測藥物 821、有原適應症藥物 24；太寬的詞 4 個）。新聞頁由每小時排程產生，本機產生的頁沒有提交。gate exit 0。
- 異常追蹤（2026-12-03 用戶決定「每個 repo 固定一個 issue」）：news-monitor.yml 最後一步 `scripts/news_health.py`（`if: always()`，不論前面成敗都跑）。異常＝本次有步驟失敗，或某個新聞來源（data/news/*.json 裡有 fetched_at 與筆數的檔，例如 google_rss、google_search、本站 *_news）連續 3 次排程收 0 則或沒更新（google_search 全部查詢失敗也算 0 則；單次 0 則可能剛好沒新聞，不算）。異常時重開本 repo 唯一的 `news-health` issue（標題「新聞排程異常追蹤（自動）」）並留言，同樣的異常不重複留言；恢復時留言並關閉。issue 不另開，歷次重開與留言就是反覆發生的紀錄；各來源連續次數存在 issue 內文的隱藏註解，不寫進 repo。google_search.py 連線失敗或回錯誤頁（feedparser 不丟例外）改算查詢失敗。
- 來源修正（2026-12-03，用戶要求檢查 CH、FR 的 google_rss 0 則與 Tw 的慈濟嘉義來源）：`scripts/process_news.py`（30 站同一份）以前只讀來源檔的 `news` 欄，存在 `articles`／`items`（Ca／Hk／Sg 是 `{"articles": {"all": [...]}}`）的來源（多站的 google_rss.json、Ca／Hk／Sg／Eu／Th 的在地新聞）一直沒被讀到；改由 `source_items()` 轉成統一格式（日期解析不了用來源檔 fetched_at），已是統一格式的不動。`scripts/fetchers/google_rss.py` 加 `parse_with_retry`（Google News 偶爾整次回空或錯誤頁，最多試 3 次、間隔 20 秒）。`scripts/news_health.py` 來源檔從 repo 移除後不再追蹤。

## 藥物頁四個新區塊：試點站（2026-12-24）

用戶 2026-12-24 決定：30 站藥物頁近似重複（英文 10 站公開藥物頁彼此重疊 28–60%，重疊藥物裡 84%（2,417/2,863）的
`predicted_indications` 逐位元組相同；首頁與多數藥物頁至今沒有被 Google 收錄），用四個新區塊做差異化，**本站是第一個試點站**，
其餘 29 站這一輪不動、推廣由用戶決定。

### 1. 藥物動力學（已做）

`scripts/build_pharmacokinetics_reviews.py`（2026-12-24 建）：公開藥物頁加「## Pharmacokinetics」區塊，內容是
**美國 FDA 核准仿單 12.3 Pharmacokinetics 段的原文節錄**（openFDA drug label，連到 DailyMed 同一份 SPL setid），
依仿單自己的小標分成 Absorption／Distribution／Metabolism／Excretion 四格；沒有小標時整段節錄 2～4 句。
- 仿單挑選與藥名比對（單一成分、主成分名相同、處方藥；INN→USAN、前驅藥／鹽類放寬）一律 import
  `scripts/build_mechanism_reviews.py` 的函式，**那支一個字都沒改**，所以兩個區塊引用的是同一份仿單規則。複方仿單不用。
- 程式自驗：節錄必須是 12.3 原文（清理後）的連續片段，不是就丟掉那一格；跳過圖表說明句（「Figure 4. …」）後若會造成
  不連續就停在前一句；每一格都要有藥動學字樣（PK_WORDS），整段一開頭就是特殊族群段（Geriatric Pharmacology…）的不收。
- 美國仿單的成分名跟本頁藥名不同時（calcipotriol→calcipotriene 等 6 頁），前言寫明「listed in the United States as …」。
- 紀錄走既有的 `action: section`（id `nz-pk-<日期>-<藥>-1`），由 `scripts/apply_drug_reviews.py` 套用；補不到的頁列進
  `docs/_data/drug_reviews_uncertain.json`（source＝pharmacokinetics）並寫明原因。
- gate（`scripts/check_seo_docs.py` 第 24 項，函式 `build_pharmacokinetics_reviews.gate_errors`）：公開頁沒有區塊也沒列待查、
  區塊內容不等於依紀錄來源重算的結果、任何一格沒有藥動學內容、同一頁兩個 Pharmacokinetics 標題 → 擋。四種都以假資料實測會擋。
- 2026-12-24 全量：公開頁 477 → 新區塊 **345**、列待查 **132**（345＋132＝477）；待查原因多是美國只有 OTC 或複方仿單
  （paracetamol、adrenaline 等）、生物製劑或只在別國上市。

### 2. 臨床試驗表（已做）

`scripts/build_trial_tables.py`（2026-12-24 建）：公開藥物頁加「## Registered Trials for the Predicted Indications」區塊，
只列「本藥 × **本頁 front matter predicted_indications**」的登記試驗，欄位照登錄原文（試驗編號、期別、狀態、收案數、起訖日），
不寫 AI 的結論、不重新抓資料——重用證據包 `data/bundles/<藥>/drug_bundle.json` 的
`drug.predicted_indications[].clinical_trials`（collectors 當初從 ClinicalTrials.gov 收的）。
- 過濾：試驗紀錄本身要提到本藥（藥名出現在 title 或 brief_summary）。證據包是依「藥名＋病名」查的，回來的結果有一部分
  其實是別的藥的試驗（例 pembrolizumab 的證據包收到 pralsetinib 的第 3 期試驗）；套這個條件後配對 256→214、頁 153→132。
- 每頁最多 12 列，依期別、收案數排序；期別寫法（PHASE2、「PHASE1, PHASE2」、EARLY_PHASE1、NA）統一成可讀寫法。
- 沒有合格試驗的頁**不加區塊、也不列待查**（「沒有登記試驗」是正常狀態，頁面原本的 Clinical Trial Evidence 段已經寫了）；
  gate 會用證據包重算確認這些頁真的沒有。
- gate（`check_seo_docs.py` 第 25 項，`build_trial_tables.gate_errors`）：表不等於依紀錄重算的結果、表跟證據包現在的試驗不一致、
  有合格試驗卻沒有表、同一頁兩個標題 → 擋；沒有 data/（Pages 建置）時只比對頁面與紀錄，照本站其他吃資料的檢查的慣例。
- 2026-12-24 全量：公開頁 477 → 新區塊 **132**、沒有合格試驗 345；表上 **649** 列。
- 注意：頁面原本的「## Clinical Trial Evidence」是 AI 寫的散文與自由格式表（120 頁有表、338 頁寫沒有試驗），這一輪沒有動它；
  那張 AI 表會過期、也無法驗證，要不要比照許可證表改成程式產生（取代 AI 表）待用戶決定。

### 3. 賦形劑：30 站的國家資料都沒有（這一輪不做）

2026-12-24 全量量測：30 站 `config/fields.yaml` 的欄位對照、以及 20 個本機有 `data/raw/*.json` 的站的實際欄位名，
**沒有任何一站的主管機關資料帶賦形劑／非活性成分**。帶「ingredient／composition」字樣的欄位全部是有效成分
（Kr `ingredients`、My `active_ingredient`、SE `ingredients_simple`、Za `ingredients`、In `short_composition2`、
UA `composition_uk`＝Склад (діючі)、CZ `substance_table`＝INN 物質表、Th `pertento_formula.json` 的 `fml` 是處方成分列，
抽樣看過也都是有效成分）。用戶指示「沒有就明講沒有，不要去外部湊」，所以不做。

### 4. 結構式／2D 圖：只評估（這一輪不做）

- 授權：PubChem 由 NCBI／NLM 維運，PubChem 自己產生的 2D 結構圖屬美國政府公開資料，可自由使用（署名 PubChem CID 與 NLM）。
- 取用：PUG-REST（`/rest/pug/compound/name/<INN>/cids/JSON`、`/compound/cid/<CID>/PNG`）**從雲端容器一律回
  503 PUGREST.ServerBusy**（2026-12-24 實測 25 個藥名全失敗、隔數分鐘重試仍 503；共用出口 IP 被限流），所以這一輪連涵蓋率
  都量不到。PUG-REST 的限制是每秒 5 次、每分鐘 400 次。
- 建議做法（不靠 PUG-REST）：`https://ftp.ncbi.nlm.nih.gov/pubchem/Compound/Extras/CID-Synonym-filtered.gz`
  （名稱→CID）與 `CID-SMILES.gz` 可以下載（2026-12-24 實測 HTTP 206，連得上），離線對出 CID 與 SMILES，再用 RDKit 在本機
  畫 2D 圖、把 PNG／SVG 存進 repo（不 hot-link，部署時不依賴外部服務），圖說附 CID 與來源。

## 在地仿單（Medsafe 資料表 4.1）區塊（2026-12-25）

用戶 2026-12-25 決定：藥物頁差異化改做**在地資料**。本站原有的作用機轉（2026-11-19）與藥物動力學（2026-12-24）
兩個區塊都取自**美國仿單**，英文 10 站之間逐字相同、反而加重跨站重複；Medsafe 資料表的 4.1「Therapeutic
indications」是紐西蘭自己核准的適應症原文，頁面上原本沒有任何地方講（快速總覽的原適應症格寫「Not recorded in
the local data」，Pharmac 給付清單只有品項與價格、沒有適應症文字）。不翻譯（本站語言就是英文）。

| 層 | 檔案 | 內容 |
|----|------|------|
| 共用 | 母 repo `.claude/local_smpc_lib.py`＋`.claude/local_smpc_medsafe.py` → `tools/txgnn/.claude/`（sync_site_tools.py 同步） | 索引與文件抓取、切段、節錄、區塊產生、紀錄寫入、gate、CLI |
| 薄殼 | `scripts/build_local_smpc_reviews.py` | 只有一份 CFG（adapter 名、段落在地字樣、鍵、頁面文字、待查說明字樣） |

- 來源：Medsafe 資料表索引 `https://www.medsafe.govt.nz/profs/Datasheet/datasheet.htm`（2,318 個 PDF 連結，有文字層）。
- **鍵是商品名，本站是 30 站裡唯一這樣的站**（用戶 2026-12-25 裁定）：Medsafe 索引列的是商品名、不是登記號，
  本站快照 `own` 是 Pharmac 品項代碼，兩邊沒有共同編號。只做正規化（去重音、小寫、只留英數字）後的**完全相符**，
  而且必須**唯一對到一筆**資料表；對到兩筆以上就換下一個商品名，整頁沒有唯一相符就列待查。
  **不做模糊比對、不做子字串、不做相似度**，命中率因此較低，照實回報。每筆紀錄記兩邊的品名原文
  （`pharmac_product`／`medsafe_product`／`medsafe_listing`）與 `match`＝"brand name (exact, unique)"，頁面上也寫明是以商品名對照。
- 只用單方品項（Pharmac 化學成分欄寫「X with Y」就是複方，不用）；節錄照原文 1～4 句、不改寫、不跳句。
- 出處句不寫資料表日期：Medsafe 索引沒有日期欄，315 份資料表只有 8 份在內文寫得出可靠的製備日期。
- 紀錄走既有的 `action: section`（id `nz-lsmpc-<日期>-<藥>-1`），由 `scripts/apply_drug_reviews.py` 套用；
  切段結果（整段原文＋來源 PDF 的 sha256）存 `config/local_smpc_sections.json`，商品名→資料表的對照存
  `config/medsafe_index.json`（gate 不連網也能重算）。查不到的進 `docs/_data/drug_reviews_uncertain.json`（source＝`local smpc`）。
- gate（`scripts/check_seo_docs.py` 第 26 項）：公開頁沒有區塊也沒列待查、區塊不等於依紀錄來源重算的結果、
  同頁兩個同名標題、商品名現在不再唯一相符到紀錄裡那份資料表——四種都擋。
- 2026-12-25 結果：公開頁 477 ＝ **新區塊 315** ＋ **列待查 162**。鍵命中率：單方品項且商品名唯一完全相符 318 頁（66.7%），
  其中 3 頁的資料表沒有可用的 4.1。待查 162 筆：159 筆沒有唯一相符的商品名（對到多筆 34、只有複方 39、
  品名不在索引 85、快照沒有品項 1），3 筆有資料表但沒有可用的 4.1。
- 驗證：`--verify` 對原始 PDF 重新切段 315 筆不符 0（另清 15 份快取真的重新下載，也是 0）；另寫一支規則不同的獨立偵測
  全量掃（引文逐字在 PDF 原文、取自 4.1 區間、Pharmac 品項屬本頁快照與頁面程式表、區塊在頁面上）五項都 0；
  待查頁逐頁複查「其實有可用 4.1」0 筆；`scripts/check_seo_docs.py` 只剩與本次無關的既有項目；
  `bash .claude/full_check.sh NZTxGNN` checker 0、skipped 0、row-status 0。
- 資料更新後要跑：`python3 scripts/build_local_smpc_reviews.py --cache <目錄>`（只補還沒有區塊、也還沒列待查的頁）→
  `python3 scripts/apply_drug_reviews.py` → `python3 scripts/check_seo_docs.py`。
