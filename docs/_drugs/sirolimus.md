---
layout: default
title: Sirolimus
parent: Model Prediction Only (L5)
nav_order: 425
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-19
monitor_inn: "SIROLIMUS"
predicted_indications: ["liposarcoma", "ovarian myxoid liposarcoma", "uterine corpus perivascular epithelioid cell tumor", "benign PEComa", "lung PEComa", "vulva sarcoma"]
description: "Sirolimus: predicted new indication Liposarcoma (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Sirolimus
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **6** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Sirolimus: Liposarcoma
{: .text-alpha }

## One-Sentence Summary

Sirolimus is an mTOR inhibitor that is marketed in New Zealand as Rapamune. The TxGNN model predicts it may be useful for **liposarcoma**. Support is thin: **1 Phase 2 single-arm trial** (a sirolimus combination, with no posted results) and no published study testing sirolimus in liposarcoma, so the evidence level is **L5**.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Liposarcoma |
| TxGNN Prediction Score | 0.9989 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for sirolimus: "Sirolimus in FYARRO is an inhibitor of mechanistic target of rapamycin kinase (mTOR, previously known as mammalian target of rapamycin). mTOR, a serine threonine kinase, is downstream of the PI3K/AKT pathway, controls key cellular processes such as cell survival, growth, and proliferation, and is commonly dysregulated in several human cancers. In cells, sirolimus binds to the immunophilin, FK Binding Protein-12 (FKBP-12), to generate an immunosuppressive complex." ([DailyMed: Fyarro (sirolimus) prescribing information, Aadi Bioscience, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0f9bb784-53e2-46f9-a65d-1c6c2a230eaf), label version 2026-09-09; accessed 2026-11-19.) Sirolimus is known to inhibit mTORC1, a kinase that drives cell growth and proliferation. Activation of the PI3K/AKT/mTOR pathway has been reported in soft tissue sarcomas, including liposarcoma. This gives a plausible biological reason to test an mTOR inhibitor in this tumour type.

This is a mechanistic argument only. The only trial found tested sirolimus together with cyclophosphamide, so sirolimus's own contribution cannot be separated out. The supporting literature is mostly reviews of targeted sarcoma therapy and papers on cancer risk after transplantation, which are indirect. The high TxGNN score is a computational prediction and does not replace clinical evidence.

---

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT02821507](https://clinicaltrials.gov/study/NCT02821507) | Phase 2 | Completed | 70 | Single-arm, multicentre trial of sirolimus plus cyclophosphamide in metastatic or unresectable myxoid liposarcoma and chondrosarcoma (2014-06 to 2021-12). No results or liposarcoma-specific data are available. |

---

<!-- review:begin nz-ct-20261224-sirolimus-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name sirolimus and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| liposarcoma | [NCT02821507](https://clinicaltrials.gov/study/NCT02821507) | Phase 2 | Completed | 70 | 2014-06 | 2021-12 |
| lung PEComa | [NCT02061397](https://clinicaltrials.gov/study/NCT02061397) | Phase 1/2 | Completed | 10 | 2014-03 | 2019-12-13 |
| lung PEComa | [NCT02432560](https://clinicaltrials.gov/study/NCT02432560) | Not applicable | Recruiting | 600 | 2015-03 | 2025-07-31 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 3 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-sirolimus-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [39796641](https://pubmed.ncbi.nlm.nih.gov/39796641/) | 2024 | Review | Cancers | Overview of novel targeted agents in soft tissue sarcoma. Indirect context only. |
| [37222206](https://pubmed.ncbi.nlm.nih.gov/37222206/) | 2023 | Review | Current Opinion in Oncology | Rationale and clinical trial results for molecular-targeted agents in advanced sarcomas. Indirect. |
| [20497911](https://pubmed.ncbi.nlm.nih.gov/20497911/) | 2010 | Review | Bulletin du Cancer | Targeted treatment of rare connective tissue tumours and sarcomas, grouped by molecular alteration. Indirect. |
| [16434506](https://pubmed.ncbi.nlm.nih.gov/16434506/) | 2006 | RCT | Journal of the American Society of Nephrology | In adult kidney transplant recipients, sirolimus after early cyclosporine withdrawal was associated with lower cancer risk. Not a sarcoma study. |
| [26093731](https://pubmed.ncbi.nlm.nih.gov/26093731/) | 2015 | Review | Transplantation Proceedings | Cancer screening in kidney transplant patients on long-term immunosuppression. Unrelated to liposarcoma efficacy. |

None of these studies tests sirolimus in liposarcoma.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2059339 | Rapamune | Sirolimus | Oral liq 1 mg per ml | Yes |
| 2109638 | Rapamune | Sirolimus | Tab 1 mg | Yes |
| 2258218 | Rapamune | Sirolimus | Tab 2 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-sirolimus-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for sirolimus. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following administration of sirolimus oral solution, the mean times to peak concentration (t max ) of sirolimus are approximately 1 hour and 2 hours in healthy subjects and renal transplant patients, respectively. The systemic availability of sirolimus is low, and was estimated to be approximately 14% after the administration of sirolimus oral solution." |
| Distribution | "The mean (± SD) blood-to-plasma ratio of sirolimus was 36 ± 18 in stable renal allograft patients, indicating that sirolimus is extensively partitioned into formed blood elements. The mean volume of distribution (V ss /F) of sirolimus is 12 ± 8 L/kg." |
| Metabolism | "Sirolimus is a substrate for both CYP3A4 and P-gp. Sirolimus is extensively metabolized in the intestinal wall and liver and undergoes counter-transport from enterocytes of the small intestine into the gut lumen." |
| Excretion | "After a single dose of [ 14 C] sirolimus oral solution in healthy volunteers, the majority (91%) of radioactivity was recovered from the feces, and only a minor amount (2.2%) was excreted in urine. The mean ± SD terminal elimination half-life (t ½ ) of sirolimus after multiple dosing in stable renal transplant patients was estimated to be about 62 ± 16 hours." |

Source: [DailyMed: sirolimus prescribing information, Major Pharmaceuticals](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1bef7d8f-524b-4218-8fef-6c3f3628d33e), label version 2026-11-24; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-sirolimus-1 -->

## Safety Considerations

Package insert warnings and contraindications are not available in the data compiled for this report. Please refer to the package insert for safety information.

**Drug Interactions:** 100 interacting drugs are recorded. Examples of the major-level interactions:
- Amphotericin B (including the lipid complex formulation)
- Mesalazine
- Balsalazide
- Clarithromycin

Moderate-level interactions include corticosteroids (hydrocortisone, dexamethasone, betamethasone, budesonide, triamcinolone), several antidiabetic agents (metformin, pioglitazone, acarbose, alogliptin, canagliflozin, dapagliflozin, chlorpropamide, albiglutide), cimetidine and aprepitant.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
- The only relevant trial is a single-arm Phase 2 study of a sirolimus combination that has no available results. No published study tests sirolimus in liposarcoma, so the evidence level is L5 and the prediction rests on mechanistic plausibility and the model score.

**To proceed, the following is needed:**
- Published results of NCT02821507, ideally with a liposarcoma-specific subgroup analysis.
- Evidence that separates sirolimus's own effect from that of its combination partner, such as a randomised or comparative study.
- Package insert warnings and contraindications for a safety review.
- Detailed mechanism-of-action data.
- An interaction-management plan, particularly for the major-level interacting drugs, in patients who would be on oncology co-medications.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Fyarro (sirolimus) prescribing information, Aadi Bioscience, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0f9bb784-53e2-46f9-a65d-1c6c2a230eaf) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: sirolimus prescribing information, Major Pharmaceuticals](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1bef7d8f-524b-4218-8fef-6c3f3628d33e) |
| 2026-12-24 | Registered trials for the predicted indications listed (3 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

