---
layout: default
title: Atezolizumab
parent: Model Prediction Only (L5)
nav_order: 49
evidence_level: L5
indication_count: 6
monitor_inn: "ATEZOLIZUMAB"
predicted_indications: ["uterine ligament adenocarcinoma", "endocervical carcinoma", "adenoid cystic carcinoma of the cervix uteri", "uterine ligament serous adenocarcinoma", "signet ring cell variant cervical mucinous adenocarcinoma", "intestinal variant cervical mucinous adenocarcinoma"]
last_modified_at: 2026-12-01
description: "Atezolizumab: predicted new indication Endocervical carcinoma (evidence level L5). Approved use: Transitional cell carcinoma"
---

# Atezolizumab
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

## Atezolizumab: From Transitional Cell Carcinoma to Endocervical Carcinoma
{: .text-alpha }

## One-Sentence Summary

Atezolizumab is a drug whose recorded original indication in the knowledge graph is transitional cell carcinoma (a relation recorded in the knowledge graph, not a confirmed approval).
The TxGNN model predicts it may be effective for **endocervical carcinoma**, with **2 clinical trials** (one Phase 2, one Phase 1) and **1 publication** that is only loosely related to this prediction.
No efficacy results are available in the data compiled for this report, so the prediction is still at the research-question stage.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Transitional cell carcinoma (relation recorded in the knowledge graph; no approved indication text is available in the local licence records) |
| Predicted New Indication | Endocervical carcinoma (the highest-ranked prediction, uterine ligament adenocarcinoma, has no supporting studies, so this report focuses on the best-supported prediction, ranked second) |
| TxGNN Prediction Score | 0.9992 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Approvals | 2 |
| Recommended Decision | Hold |

**Note on evidence level:** The two trials study cervical cancer broadly (recurrent, persistent or metastatic cervical cancer; node-positive locally advanced cervical cancer). Neither is shown to be restricted to endocervical carcinoma, and the one publication covers small cell neuroendocrine carcinoma of the cervix, a different histology. Because no cited study directly addresses endocervical carcinoma itself, the evidence level is capped at L5, even though the underlying data pack scored it L2.

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for atezolizumab: "PD L1 may be expressed on tumor cells and/or tumor infiltrating immune cells and can contribute to the inhibition of the anti-tumor immune response in the tumor microenvironment. Binding of PD L1 to the PD 1 and B7.1 receptors found on T cells and antigen presenting cells suppresses cytotoxic T-cell activity, T-cell proliferation and cytokine production. […] Atezolizumab is a monoclonal antibody that binds to PD L1 and blocks its interactions with both PD 1 and B7.1 receptors." ([DailyMed: Tecentriq (atezolizumab) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6fa682c9-a312-4932-9831-f286908660ee), label version 2026-10-13; accessed 2026-11-19.) Atezolizumab is known as a PD-L1-directed antibody, and this is general background rather than something taken from the data provided. Blocking PD-L1 may restore T-cell activity against tumours, which is the rationale behind its use in transitional cell (urothelial) carcinoma.

The link to cervical cancer is plausible but unproven here. Both are solid tumours in which immune checkpoint signalling can help cancer cells evade immune attack. The trials combine atezolizumab with bevacizumab (an anti-VEGF antibody) or with chemoradiotherapy as an immune primer. These designs are consistent with the proposed mechanism, but the data compiled for this report contain no efficacy outcomes, so the link rests on trial design only.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT02921269](https://clinicaltrials.gov/study/NCT02921269) | Phase 2 | Completed | 11 | Atezolizumab plus bevacizumab in recurrent, persistent or metastatic cervical cancer. Small study; no results provided. |
| [NCT03738228](https://clinicaltrials.gov/study/NCT03738228) | Phase 1 | Completed | 40 | Atezolizumab as an immune primer and with extended-field chemoradiotherapy in node-positive locally advanced cervical cancer. Focus on immune activation and feasibility; no results provided. |

<!-- review:begin nz-ct-20261224-atezolizumab-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name atezolizumab and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| endocervical carcinoma | [NCT02921269](https://clinicaltrials.gov/study/NCT02921269) | Phase 2 | Completed | 11 | 2017-03-10 | 2021-01-13 |
| endocervical carcinoma | [NCT03738228](https://clinicaltrials.gov/study/NCT03738228) | Phase 1 | Completed | 40 | 2019-01-07 | 2025-09-12 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 2 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-atezolizumab-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [37467967](https://pubmed.ncbi.nlm.nih.gov/37467967/) | 2023 | Review | Biomedical Journal | Review of small cell neuroendocrine carcinoma of the cervix, a rare and aggressive tumour. Evidence is limited to case series and case reports, and treatment has followed small cell lung cancer approaches. Not specific to endocervical carcinoma or atezolizumab. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2655233 | Baxter | Atezolizumab | Inj 1 mg for ECP | Yes |
| 2524953 | Tecentriq | Atezolizumab | Inj 60 mg per ml, 20 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-atezolizumab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for atezolizumab. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "The volume of distribution at steady state is 6.9 L." |
| Elimination | "The clearance (CV%) is 0.2 L/day (29%) and the terminal half-life is 27 days. Atezolizumab clearance was found to decrease over time, with a mean maximal reduction (CV%) from baseline value of 17% (41%); however, the decrease in clearance was not considered clinically relevant." |

Source: [DailyMed: Tecentriq (atezolizumab) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6fa682c9-a312-4932-9831-f286908660ee), label version 2026-11-13; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-atezolizumab-1 -->

<!-- review:begin nz-lsmpc-20261225-atezolizumab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Tecentriq, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Intravenous Tecentriq and Tecentriq SC
> Early-stage non-small cell lung cancer

Source: [Tecentriq — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Tecentriqinf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2524953; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-atezolizumab-1 -->

## Safety Considerations

- **Drug Interactions:** 75 interactions were identified. Examples:
  - **Major:** adalimumab, baricitinib, BCG live vaccine (Tice substrain).
  - **Moderate:** corticosteroids (hydrocortisone, prednisone, prednisolone, dexamethasone, methylprednisolone, budesonide, betamethasone, triamcinolone, deflazacort), roflumilast, azathioprine, anakinra, alemtuzumab, alefacept, and several vaccines (tetanus toxoid, anthrax, adenovirus).

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The TxGNN score is high (0.9992), and two completed trials exist in cervical cancer. However, neither shows results, both are small or early phase, and no cited study directly addresses endocervical carcinoma. The other five predictions have no trial or literature support at all.

**To proceed, the following is needed:**
- Published efficacy and safety results for NCT02921269 and NCT03738228, with the histology breakdown (endocervical subgroup)
- Mechanism of action data, which is currently missing
- Package insert warnings and contraindications from Medsafe, which is currently a blocking gap for safety screening
- Approved indication text for the New Zealand licences, to confirm the actual labelled uses

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Tecentriq (atezolizumab) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6fa682c9-a312-4932-9831-f286908660ee) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Tecentriq (atezolizumab) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6fa682c9-a312-4932-9831-f286908660ee) |
| 2026-12-24 | Registered trials for the predicted indications listed (2 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Tecentriq added as a quotation | Added a sourced section | [Tecentriq — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Tecentriqinf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

